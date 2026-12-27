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

import cats.effect.{ExitCode, IO, IOApp, Resource}
import cats.syntax.all.*
import com.comcast.ip4s.*
import fs2.{Chunk, Stream}
import fs2.io.net.{Network, Socket}
import scodec.Attempt
import scodec.bits.ByteVector
import hognose.core.net.FrameTransport
import hognose.cql.ValueCodec
import hognose.cql.codec.all.*
import hognose.protocol.{ProtocolVersion, Value}
import hognose.protocol.frame.{Direction, Envelope, Flags, FrameBody, Opcode}
import hognose.protocol.message.*
import hognose.protocol.types.DataType

import java.net.StandardSocketOptions
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

/** A stand-in for a Cassandra node that answers what a [[Workload]] of either driver sends, over
  * TCP on 127.0.0.1, without compression:
  *   - OPTIONS with SUPPORTED, STARTUP and REGISTER with READY, `USE` with SetKeyspace;
  *   - `system.local` with one row for itself (data center `datacenter1`, one token),
  *     `system.peers_v2` and `system.peers` with no rows, `system_schema` and
  *     `system_virtual_schema` tables with no rows, any other QUERY with ERROR Invalid;
  *   - PREPARE of the three statements of the workloads, and EXECUTE of them with the data of
  *     [[Schema]]: the `kv` row of the id, nothing for a write, and the pages of the partition 0 of
  *     `wide` (any other partition is empty). Paging states are the next row's offset as an int.
  *
  * Each connection answers its requests in order. With `serviceMicros` above 0, each EXECUTE takes
  * that long (a spin on the node's thread) and its response goes out on its own, as a node's
  * responses arrive spread over time; at 0, the answers to the requests read together leave in one
  * write.
  *
  * It runs in its own JVM ([[main]]), so that its work does not share the client's runtime. It
  * prints `port <n>` when it listens, then answers commands on standard input, one per line:
  *   - `reset <batch>`: starts counting EXECUTEs in batches of `<batch>`; answers `ok`.
  *   - `stats`: answers `stats <batches> <turnaround µs> <span µs>`: the batches completed since
  *     the reset, the mean time from the last response of a batch to the first request of the next
  *     (the client's turnaround: decoding the last responses, completing the batch, starting the
  *     next), and the mean time from the first request of a batch to its last response.
  */
object FakeNode extends IOApp:

  def run(args: List[String]): IO[ExitCode] =
    val stats = new Stats
    listen(args.headOption.fold(0L)(_.toLong), stats).use { port =>
      IO.println(s"port $port") >> IO(System.out.flush()) >> commands(stats).as(ExitCode.Success)
    }

  /** Serves every connection to the returned port until released, as described above. */
  def listen(serviceMicros: Long, stats: Stats = new Stats): Resource[IO, Int] =
    Network[IO].bind(SocketAddress(ip"127.0.0.1", Port.Wildcard)).flatMap { server =>
      val port = server.address.asIpUnsafe.port.value
      server.accept
        .map { socket =>
          Stream.eval(connection(socket, serviceMicros * 1000L, port, stats).handleError(_ => ()))
        }
        .parJoinUnbounded
        .compile
        .drain
        .background
        .as(port)
    }

  /** Answers the commands until standard input ends: the parent is gone. */
  private def commands(stats: Stats): IO[Unit] =
    fs2.io
      .stdinUtf8[IO](1024)
      .through(fs2.text.lines)
      .map(_.trim)
      .filter(_.nonEmpty)
      .evalMap { line =>
        val reply = line.split(' ').toList match
          case "reset" :: batch :: Nil => stats.reset(batch.toInt); "ok"
          case "stats" :: Nil          => stats.report
          case _                       => s"unknown command $line"
        IO.println(reply) >> IO(System.out.flush())
      }
      .compile
      .drain

  private def connection(socket: Socket[IO], service: Long, port: Int, stats: Stats): IO[Unit] =
    socket.setOption(StandardSocketOptions.TCP_NODELAY, java.lang.Boolean.TRUE) >>
      FrameTransport[IO](socket).flatMap { transport =>
        transport.incoming.chunks
          .evalMap { requests =>
            IO {
              val now = System.nanoTime()
              requests.foreach(request => if request.opcode == Opcode.Execute then stats.read(now))
              requests.map(answer(_, port))
            }.flatMap { answers =>
              if service == 0 then
                transport.write(answers.map(_.envelope)) >> IO(answers.foreach(sent(_, stats)))
              else
                answers.traverse_ { answer =>
                  IO(spin(service)).whenA(answer.paced) >>
                    transport.write(Chunk(answer.envelope)) >> IO(sent(answer, stats))
                }
            }
          }
          .compile
          .drain
      }

  private def sent(answer: Answer, stats: Stats): Unit =
    if answer.paced then stats.answered(System.nanoTime())

  private def spin(nanos: Long): Unit =
    val until = System.nanoTime() + nanos
    while System.nanoTime() < until do Thread.onSpinWait()

  /** The response to a request, and whether it is an EXECUTE, which is paced and counted. */
  private final case class Answer(envelope: Envelope, paced: Boolean)

  private def answer(request: Envelope, port: Int): Answer =
    val version = request.version
    val stream  = request.stream
    Messages.decodeRequestEnvelope(request).toEither match
      case Left(err) =>
        Answer(
          respond(version, stream, error(ErrorKind.ProtocolError, err.messageWithContext)),
          false
        )
      case Right(FrameBody(_, _, _, message)) =>
        message match
          case Request.Execute(id, _, parameters) =>
            Answer(execute(version, stream, id, parameters), true)
          case other => Answer(respond(version, stream, reply(other, version, port)), false)

  private def reply(request: Request, version: ProtocolVersion, port: Int): Response = request match
    case Request.Options             => Response.Supported(Supported)
    case Request.Startup(_)          => Response.Ready
    case Request.Register(_)         => Response.Ready
    case Request.Query(statement, _) =>
      val words = statement.trim.toLowerCase
      if words.startsWith("use ") then
        Response.Result(
          ResultBody.SetKeyspace(statement.trim.drop(4).trim.stripPrefix("\"").stripSuffix("\""))
        )
      else if words.contains("system.local") then Response.Result(local(port))
      else if words.contains("system.peers_v2") then Response.Result(empty(PeersV2))
      else if words.contains("system.peers") then Response.Result(empty(PeersV1))
      else if words.contains("system_schema.") || words.contains("system_virtual_schema.") then
        Response.Result(ResultBody.Rows(RowsMetadata(0, None, Some(Nil)), Vector.empty))
      else error(ErrorKind.Invalid, s"the fake node does not know $statement")
    case Request.Prepare(statement, _) =>
      Statements.get(normalized(statement)) match
        case Some(prepared) =>
          // v4 has no result metadata id
          val id = prepared.result.resultMetadataId.filter(_ => version == ProtocolVersion.V5)
          Response.Result(prepared.result.copy(resultMetadataId = id))
        case None => error(ErrorKind.Invalid, s"the fake node cannot prepare $statement")
    case other => error(ErrorKind.ProtocolError, s"the fake node does not answer ${other.opcode}")

  private def error(kind: ErrorKind, message: String): Response =
    Response.Error(ErrorBody(kind, message))

  private def respond(version: ProtocolVersion, stream: Short, response: Response): Envelope =
    attempt(Messages.responseEnvelope(version, stream, FrameBody[Response](response)))

  // ---- the workload's statements ------------------------------------------------------------

  private val Supported: Map[String, List[String]] =
    Map("PROTOCOL_VERSIONS" -> List("4/v4", "5/v5"), "CQL_VERSION" -> List("3.4.7"))

  private def normalized(statement: String): String =
    statement.trim.replaceAll("\\s+", " ")

  private def column(table: String, name: String, dataType: DataType): ColumnSpec =
    ColumnSpec(Schema.Keyspace, table, name, dataType)

  private final case class Statement(id: ByteVector, result: ResultBody.Prepared)

  private def statement(tag: Byte, variables: List[ColumnSpec], columns: List[ColumnSpec]) =
    val id = ByteVector.fill(16)(tag)
    Statement(
      id,
      ResultBody.Prepared(
        id,
        Some(ByteVector.fill(16)((tag + 1).toByte)),
        PreparedMetadata(List(0), variables),
        RowsMetadata(columns.size, None, Some(columns))
      )
    )

  private val KvColumns   = List(column("kv", "v", DataType.Varchar))
  private val WideColumns = List(
    column("wide", "c", DataType.Int),
    column("wide", "name", DataType.Varchar),
    column("wide", "amount", DataType.Bigint),
    column("wide", "score", DataType.Double),
    column("wide", "id", DataType.Uuid),
    column("wide", "at", DataType.Timestamp)
  )

  private val KvRead = statement(1, List(column("kv", "id", DataType.Int)), KvColumns)

  private val KvWrite = statement(
    3,
    List(column("kv", "id", DataType.Int), column("kv", "v", DataType.Varchar)),
    Nil
  )

  private val WideScan = statement(5, List(column("wide", "p", DataType.Int)), WideColumns)

  private val Statements: Map[String, Statement] = Map(
    "SELECT v FROM kv WHERE id = ?"                               -> KvRead,
    "INSERT INTO kv (id, v) VALUES (?, ?)"                        -> KvWrite,
    "SELECT c, name, amount, score, id, at FROM wide WHERE p = ?" -> WideScan
  )

  /** Encoded RESULT bodies, by what they answer: a `kv` row, a page of `wide`, a write. */
  private val bodies = new ConcurrentHashMap[(ProtocolVersion, Any), ByteVector]()

  private def body(version: ProtocolVersion, key: Any)(result: => ResultBody): ByteVector =
    bodies.computeIfAbsent(
      (version, key),
      _ => attempt(Messages.encodeResponse(version, Response.Result(result)))
    )

  private def execute(
      version: ProtocolVersion,
      stream: Short,
      id: ByteVector,
      parameters: QueryParameters
  ): Envelope =
    val values = parameters.values match
      case QueryValues.Positional(values) => values
      case QueryValues.Named(named)       => named.map(_._2)
    val skip                      = parameters.skipMetadata
    def first: Int                = values.headOption.flatMap(intOf).getOrElse(-1)
    def result(bytes: ByteVector) =
      Envelope(version, Direction.Response, Flags.empty, stream, Opcode.Result, bytes)
    if id == KvRead.id then
      val key = first
      result(body(version, ("kv", key, skip)) {
        val rows =
          if key >= 0 && key < Schema.KvRows then Vector(Vector(cell(text, Schema.valueOf(key))))
          else Vector.empty
        ResultBody.Rows(RowsMetadata(1, None, Option.unless(skip)(KvColumns)), rows)
      })
    else if id == KvWrite.id then result(body(version, "void")(ResultBody.Void))
    else if id == WideScan.id then
      val p      = first
      val offset = parameters.pagingState.flatMap(state => intOf(Value.Present(state))).getOrElse(0)
      val size   = parameters.pageSize.filter(_ > 0).getOrElse(Schema.WideRows)
      result(body(version, ("wide", p, offset, size, skip))(page(p, offset, size, skip)))
    else respond(version, stream, error(ErrorKind.Unprepared(id), "unknown prepared id"))

  /** The rows `offset` to `offset + size` of the partition `p` of `wide`, with the paging state of
    * the next row if there are more, and their columns unless `skip`.
    */
  private[bench] def page(p: Int, offset: Int, size: Int, skip: Boolean): ResultBody =
    val rows = if p == 0 then (offset until math.min(offset + size, Schema.WideRows)) else 0 until 0
    val next = rows.lastOption.map(_ + 1).filter(_ < Schema.WideRows)
    val state = next.map(n => ByteVector.fromInt(n))
    ResultBody.Rows(
      RowsMetadata(WideColumns.size, state, Option.unless(skip)(WideColumns)),
      rows.toVector.map { c =>
        val row = Schema.wideRow(p, c)
        Vector(
          cell(int, row.c),
          cell(text, row.name),
          cell(bigint, row.amount),
          cell(double, row.score),
          cell(uuid, row.id),
          cell(timestamp, row.at)
        )
      }
    )

  private def intOf(value: Value): Option[Int] = value match
    case Value.Present(bytes) => int.decodeValue(Some(bytes)).toOption
    case _                    => None

  private def cell[A](codec: ValueCodec[A], a: A): Option[ByteVector] =
    codec.encodeValue(a) match
      case Right(Value.Present(bytes)) => Some(bytes)
      case _                           => None

  // ---- system tables ------------------------------------------------------------------------

  private val HostId = new UUID(0x5ca1a5a17dL, 1L)

  private val SchemaVersion = new UUID(0x5c4e3aL, 1L)

  private val Loopback: IpAddress = ip"127.0.0.1"

  private def system(table: String, name: String, dataType: DataType): ColumnSpec =
    ColumnSpec("system", table, name, dataType)

  private def local(port: Int): ResultBody =
    val cells: List[(String, DataType, Option[ByteVector])] = List(
      ("key", DataType.Varchar, cell(text, "local")),
      ("bootstrapped", DataType.Varchar, cell(text, "COMPLETED")),
      ("broadcast_address", DataType.Inet, cell(inet, Loopback)),
      ("cluster_name", DataType.Varchar, cell(text, "fake")),
      ("cql_version", DataType.Varchar, cell(text, "3.4.7")),
      ("data_center", DataType.Varchar, cell(text, "datacenter1")),
      ("host_id", DataType.Uuid, cell(uuid, HostId)),
      ("listen_address", DataType.Inet, cell(inet, Loopback)),
      ("native_protocol_version", DataType.Varchar, cell(text, "5")),
      ("partitioner", DataType.Varchar, cell(text, "org.apache.cassandra.dht.Murmur3Partitioner")),
      ("rack", DataType.Varchar, cell(text, "rack1")),
      ("release_version", DataType.Varchar, cell(text, "5.0.0")),
      ("rpc_address", DataType.Inet, cell(inet, Loopback)),
      ("rpc_port", DataType.Int, cell(int, port)),
      ("schema_version", DataType.Uuid, cell(uuid, SchemaVersion)),
      ("tokens", DataType.Set(DataType.Varchar), cell(set(text), Set("0")))
    )
    ResultBody.Rows(
      RowsMetadata(cells.size, None, Some(cells.map((name, t, _) => system("local", name, t)))),
      Vector(cells.map(_._3).toVector)
    )

  private val PeersV2: List[ColumnSpec] = List(
    system("peers_v2", "peer", DataType.Inet),
    system("peers_v2", "peer_port", DataType.Int),
    system("peers_v2", "data_center", DataType.Varchar),
    system("peers_v2", "host_id", DataType.Uuid),
    system("peers_v2", "native_address", DataType.Inet),
    system("peers_v2", "native_port", DataType.Int),
    system("peers_v2", "rack", DataType.Varchar),
    system("peers_v2", "release_version", DataType.Varchar),
    system("peers_v2", "schema_version", DataType.Uuid),
    system("peers_v2", "tokens", DataType.Set(DataType.Varchar))
  )

  private val PeersV1: List[ColumnSpec] = List(
    system("peers", "peer", DataType.Inet),
    system("peers", "data_center", DataType.Varchar),
    system("peers", "host_id", DataType.Uuid),
    system("peers", "rack", DataType.Varchar),
    system("peers", "release_version", DataType.Varchar),
    system("peers", "rpc_address", DataType.Inet),
    system("peers", "schema_version", DataType.Uuid),
    system("peers", "tokens", DataType.Set(DataType.Varchar))
  )

  private def empty(columns: List[ColumnSpec]): ResultBody =
    ResultBody.Rows(RowsMetadata(columns.size, None, Some(columns)), Vector.empty)

  private def attempt[A](result: Attempt[A]): A =
    result.fold(err => throw new IllegalStateException(err.messageWithContext), identity)

  /** Batches of EXECUTEs across every connection, as described for `stats`. */
  final class Stats:
    private var batch       = 1
    private var count       = 0L
    private var batchStart  = -1L
    private var batchEnd    = -1L
    private var batches     = 0L
    private var turnaround  = 0L
    private var turnarounds = 0L
    private var span        = 0L

    def reset(size: Int): Unit = synchronized {
      batch = math.max(1, size)
      count = 0; batchStart = -1; batchEnd = -1
      batches = 0; turnaround = 0; turnarounds = 0; span = 0
    }

    def read(now: Long): Unit = synchronized {
      if batchEnd >= 0 then
        turnaround += now - batchEnd
        turnarounds += 1
        batchEnd = -1
      if batchStart < 0 then batchStart = now
    }

    def answered(now: Long): Unit = synchronized {
      count += 1
      if count % batch == 0 && batchStart >= 0 then
        span += now - batchStart
        batches += 1
        batchStart = -1
        batchEnd = now
    }

    def report: String = synchronized {
      def micros(total: Long, count: Long) = if count == 0 then 0.0 else total / count / 1000.0
      String.format(
        java.util.Locale.ROOT,
        "stats %d %.1f %.1f",
        batches,
        micros(turnaround, turnarounds),
        micros(span, batches)
      )
    }
