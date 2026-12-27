/*
 * Copyright 2026 hognose contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package hognose.bench

import org.openjdk.jmh.annotations.*
import scodec.Attempt
import scodec.bits.BitVector
import hognose.cql.{Decoder, ValueCodec}
import hognose.cql.codec.all.*
import hognose.protocol.{ProtocolVersion, Value}
import hognose.protocol.frame.{Direction, Envelope, Flags, Opcode, Segment, SegmentStream}
import hognose.protocol.message.{Messages, Response, ResultBody, RowsMetadata}

import java.util.UUID
import java.util.concurrent.TimeUnit

/** The codecs on the hot paths, without effects or sockets, to measure (with `-prof gc`) what a
  * change to them saves:
  *   - `encodeExecute`: the EXECUTE of [[ReadPathBench.request]] to its envelope, per request.
  *   - `encodeSegments`: [[DriverBench.Concurrency]] such envelopes packed into v5 segments and
  *     encoded with their CRCs, as the write loop sends a batch; per envelope.
  *   - `decodePage`: a RESULT Rows page of [[FakeNode]]'s 5000 `wide` rows, without metadata as
  *     `skip_metadata` asks, decoded to its frame body and then every row to a [[Schema.WideRow]],
  *     as `scan` does with each page; per row.
  *   - `decodeSeatRows`: a RESULT Rows of [[SeatRows]] rows with two maps of [[SeatsPerMap]]
  *     entries, `smallint` to `uuid`, decoded in the same way, like a seat map; per row.
  *   - `decodeSegment`: the v5 segment that carries it, about 50 KB, with its CRCs checked.
  *
  * {{{
  * sbt "bench/Jmh/run -prof gc CodecBench"
  * }}}
  */
@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.Throughput))
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 5, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1, jvmArgsAppend = Array("-Xms1g", "-Xmx1g"))
class CodecBench:
  import CodecBench.*

  @Benchmark
  def encodeExecute(): Envelope =
    attempt(Messages.requestEnvelope(ProtocolVersion.V5, 1, ReadPathBench.request))

  @Benchmark
  @OperationsPerInvocation(DriverBench.Concurrency)
  def encodeSegments(): Long =
    val codec = Segment.codec()
    attempt(SegmentStream.pack(batch)).foldLeft(0L)((size, segment) =>
      size + attempt(codec.encode(segment)).size
    )

  @Benchmark
  @OperationsPerInvocation(PageRows)
  def decodePage(): Long =
    attempt(Messages.decodeResponseEnvelope(page)).message match
      case Response.Result(ResultBody.Rows(_, rows)) =>
        rows.foldLeft(0L) { (sum, row) =>
          wide.decodeAt(row, 0).fold(err => sys.error(err.toString), sum + _.checksum)
        }
      case other => sys.error(s"unexpected $other")

  @Benchmark
  @OperationsPerInvocation(SeatRows)
  def decodeSeatRows(): Long =
    attempt(Messages.decodeResponseEnvelope(seats)).message match
      case Response.Result(ResultBody.Rows(_, rows)) =>
        rows.foldLeft(0L) { (sum, row) =>
          seatRow
            .decodeAt(row, 0)
            .fold(err => sys.error(err.toString), (_, held, sold) => sum + held.size + sold.size)
        }
      case other => sys.error(s"unexpected $other")

  @Benchmark
  def decodeSegment(): Segment = attempt(Segment.codec().decodeValue(seatSegment))

object CodecBench:

  /** Rows in a page of `decodePage`: the drivers' default page size. */
  final val PageRows = 5000

  final val SeatRows    = 50
  final val SeatsPerMap = 20

  private val batch: List[Envelope] =
    List.tabulate(DriverBench.Concurrency) { stream =>
      attempt(Messages.requestEnvelope(ProtocolVersion.V5, stream.toShort, ReadPathBench.request))
    }

  private val page: Envelope =
    result(FakeNode.page(0, 0, PageRows, skip = true))

  private val seatRow: Decoder[(Short, Map[Short, UUID], Map[Short, UUID])] =
    smallint *: map(smallint, uuid) *: map(smallint, timeuuid)

  private val seats: Envelope =
    def cell[A](codec: ValueCodec[A], a: A) = codec.encodeValue(a) match
      case Right(Value.Present(bytes)) => Some(bytes)
      case other                       => sys.error(s"unexpected $other")
    def taken(from: Int) = List
      .tabulate(SeatsPerMap)(i =>
        (from + i).toShort -> new UUID(0x1000L | (i.toLong << 32), i.toLong)
      )
      .toMap
    val rows = Vector.tabulate(SeatRows)(row =>
      Vector(
        cell(smallint, row.toShort),
        cell(map(smallint, uuid), taken(1)),
        cell(map(smallint, timeuuid), taken(1 + SeatsPerMap))
      )
    )
    result(ResultBody.Rows(RowsMetadata(3, None, None), rows))

  private val seatSegment: BitVector =
    attempt(SegmentStream.pack(List(seats))) match
      case List(segment) => attempt(Segment.codec().encode(segment))
      case other         => sys.error(s"${other.size} segments")

  private def result(rows: ResultBody): Envelope =
    Envelope(
      ProtocolVersion.V5,
      Direction.Response,
      Flags.empty,
      1,
      Opcode.Result,
      attempt(
        Messages.encodeResponse(
          ProtocolVersion.V5,
          Response.Result(rows)
        )
      )
    )

  /** The decoder of `scan` in [[HognoseWorkload]]. */
  private val wide: Decoder[Schema.WideRow] =
    (int *: text *: bigint *: double *: uuid *: timestamp).to[Schema.WideRow]

  private def attempt[A](result: Attempt[A]): A =
    result.fold(err => throw new IllegalStateException(err.messageWithContext), identity)
