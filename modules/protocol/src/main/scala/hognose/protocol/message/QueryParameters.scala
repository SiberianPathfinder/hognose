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

package hognose.protocol.message

import scodec.{Attempt, Codec, DecodeResult, Err, SizeBound}
import scodec.bits.{BitVector, ByteVector}
import hognose.protocol.{Consistency, ProtocolVersion, Value}
import hognose.protocol.notation.Notation

/** Bound values of a QUERY or EXECUTE. */
enum QueryValues:
  /** Values in bind-marker order. An empty list sends no values at all. */
  case Positional(values: List[Value])

  /** Values by bind-marker name (flag 0x40). Sent with the Values flag even when empty. */
  case Named(values: List[(String, Value)])

object QueryValues:
  val empty: QueryValues = Positional(Nil)

/** The `<query_parameters>` shared by QUERY and EXECUTE (spec §4.1.4):
  * `<consistency><flags>[values][page_size][paging_state][serial_consistency][timestamp][keyspace][now_in_seconds]`.
  *
  * Flags are a `[byte]` in v4 and an `[int]` in v5. They are derived from which fields are set, so
  * they cannot disagree with the fields.
  *
  * @param pageSize
  *   rows per page; `None` asks for the whole result in one page.
  * @param pagingState
  *   the opaque state from the previous page's `RowsMetadata`, to fetch the next page.
  * @param serialConsistency
  *   consistency of the Paxos phase of conditional updates (SERIAL or LOCAL_SERIAL).
  * @param defaultTimestamp
  *   write timestamp in microseconds since the epoch, replacing the server-assigned one.
  * @param keyspace
  *   v5 only (flag 0x80): run the query in this keyspace instead of the connection's.
  * @param nowInSeconds
  *   v5 only (flag 0x100): the server's notion of "now" for TTL and expiration, meant for tests.
  */
final case class QueryParameters(
    consistency: Consistency,
    values: QueryValues = QueryValues.empty,
    skipMetadata: Boolean = false,
    pageSize: Option[Int] = None,
    pagingState: Option[ByteVector] = None,
    serialConsistency: Option[Consistency] = None,
    defaultTimestamp: Option[Long] = None,
    keyspace: Option[String] = None,
    nowInSeconds: Option[Int] = None
)

object QueryParameters:
  private val Values            = 0x01
  private val SkipMetadata      = 0x02
  private val PageSize          = 0x04
  private val PagingState       = 0x08
  private val SerialConsistency = 0x10
  private val DefaultTimestamp  = 0x20
  private val NamesForValues    = 0x40
  private val Keyspace          = 0x80
  private val NowInSeconds      = 0x100
  private val KnownV4           = 0x7f
  private val KnownV5           = 0x1ff

  private val positional: Codec[List[Value]]      = Notation.shortList(Notation.value)
  private val named: Codec[List[(String, Value)]] =
    Notation.shortList(Notation.string :: Notation.value)
  private val pagingState: Codec[ByteVector] = Wire.nonNullBytes("paging state")

  /** v4 flags are a `[byte]` with the bits 0x01–0x40; v5 flags are an `[int]` that adds 0x80
    * (keyspace) and 0x100 (now in seconds). Encoding `keyspace` or `nowInSeconds` in v4 fails, and
    * so does decoding any flag bit the version does not define.
    */
  def codec(version: ProtocolVersion): Codec[QueryParameters] =
    val flagsCodec: Codec[Int] = version match
      case ProtocolVersion.V4 => Notation.byte
      case ProtocolVersion.V5 => Notation.int
    val known: Int = version match
      case ProtocolVersion.V4 => KnownV4
      case ProtocolVersion.V5 => KnownV5

    new Codec[QueryParameters]:
      def sizeBound: SizeBound = SizeBound.atLeast(24L)

      def encode(p: QueryParameters): Attempt[BitVector] =
        for
          _ <- Wire.requireV5(version, "keyspace in QUERY parameters", p.keyspace.isDefined)
          _ <- Wire.requireV5(
            version,
            "now_in_seconds in QUERY parameters",
            p.nowInSeconds.isDefined
          )
          bits <- Wire.concat(
            Notation.consistency.encode(p.consistency),
            flagsCodec.encode(flagsOf(p)),
            valuesCodec(p.values),
            Wire.optional(p.pageSize, Notation.int),
            Wire.optional(p.pagingState, pagingState),
            Wire.optional(p.serialConsistency, Notation.consistency),
            Wire.optional(p.defaultTimestamp, Notation.long),
            Wire.optional(p.keyspace, Notation.string),
            Wire.optional(p.nowInSeconds, Notation.int)
          )
        yield bits

      def decode(bits: BitVector): Attempt[DecodeResult[QueryParameters]] =
        for
          consistency <- Notation.consistency.decode(bits)
          flagsResult <- flagsCodec.decode(consistency.remainder)
          flags = flagsResult.value
          _        <- Wire.checkFlags(flags, known, "query parameters")
          values   <- decodeValues(flags, flagsResult.remainder)
          pageSize <- Wire.optionalWhen((flags & PageSize) != 0, Notation.int, values.remainder)
          state    <- Wire.optionalWhen((flags & PagingState) != 0, pagingState, pageSize.remainder)
          serial   <- Wire.optionalWhen(
            (flags & SerialConsistency) != 0,
            Notation.consistency,
            state.remainder
          )
          timestamp <- Wire.optionalWhen(
            (flags & DefaultTimestamp) != 0,
            Notation.long,
            serial.remainder
          )
          keyspace <- Wire.optionalWhen(
            (flags & Keyspace) != 0,
            Notation.string,
            timestamp.remainder
          )
          nowInSeconds <- Wire.optionalWhen(
            (flags & NowInSeconds) != 0,
            Notation.int,
            keyspace.remainder
          )
        yield DecodeResult(
          QueryParameters(
            consistency = consistency.value,
            values = values.value,
            skipMetadata = (flags & SkipMetadata) != 0,
            pageSize = pageSize.value,
            pagingState = state.value,
            serialConsistency = serial.value,
            defaultTimestamp = timestamp.value,
            keyspace = keyspace.value,
            nowInSeconds = nowInSeconds.value
          ),
          nowInSeconds.remainder
        )

  /** The flags that the fields of `p` imply. */
  private[message] def flagsOf(p: QueryParameters): Int =
    valuesFlags(p.values) |
      Wire.when(p.skipMetadata, SkipMetadata) |
      Wire.when(p.pageSize.isDefined, PageSize) |
      Wire.when(p.pagingState.isDefined, PagingState) |
      Wire.when(p.serialConsistency.isDefined, SerialConsistency) |
      Wire.when(p.defaultTimestamp.isDefined, DefaultTimestamp) |
      Wire.when(p.keyspace.isDefined, Keyspace) |
      Wire.when(p.nowInSeconds.isDefined, NowInSeconds)

  /** The flag bits that the values kind selects. */
  private def valuesFlags(values: QueryValues): Int = values match
    case QueryValues.Positional(Nil) => 0
    case QueryValues.Positional(_)   => Values
    case QueryValues.Named(_)        => Values | NamesForValues

  /** The values bytes that follow the flags; nothing when there are no values. */
  private def valuesCodec(values: QueryValues): Attempt[BitVector] = values match
    case QueryValues.Positional(Nil) => Attempt.successful(BitVector.empty)
    case QueryValues.Positional(vs)  => positional.encode(vs)
    case QueryValues.Named(vs)       => named.encode(vs)

  private def decodeValues(flags: Int, bits: BitVector): Attempt[DecodeResult[QueryValues]] =
    val hasValues = (flags & Values) != 0
    val hasNames  = (flags & NamesForValues) != 0
    if hasNames && !hasValues then
      Attempt.failure(Err("query parameters set the names flag (0x40) without the values flag"))
    else if hasNames then named.decode(bits).map(_.map(QueryValues.Named(_)))
    else if hasValues then positional.decode(bits).map(_.map(QueryValues.Positional(_)))
    else Attempt.successful(DecodeResult(QueryValues.empty, bits))
