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

import cats.effect.{IO, Resource}
import cats.effect.unsafe.implicits.global
import cats.syntax.all.*
import com.comcast.ip4s.{IpAddress, SocketAddress}
import fs2.{Chunk, Stream}
import org.openjdk.jmh.annotations.*
import scodec.Attempt
import scodec.bits.ByteVector
import hognose.core.{CassandraError, Compression, Connection}
import hognose.core.net.{FrameTransport, Multiplexer, RequestOptions}
import hognose.cql.*
import hognose.cql.codec.all.*
import hognose.protocol.{Consistency, ProtocolVersion, Value}
import hognose.protocol.frame.{Direction, Envelope, FrameBody, Flags, Opcode}
import hognose.protocol.message.*
import hognose.protocol.types.DataType

import java.util.concurrent.{Executors, TimeUnit}
import scala.compiletime.uninitialized
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.*

/** The client side of a connection without a network or a node: what hognose spends per response
  * once the bytes are there. Every result is in responses per second.
  *
  *   - `incoming`: [[DriverBench.Concurrency]] responses read by [[FrameTransport.incoming]], as a
  *     node sends them: one v5 segment, read [[MemorySocket.ReadSize]] bytes at a time. This is the
  *     read loop up to envelopes, without handing them to their requests.
  *   - `exchange`: [[DriverBench.Concurrency]] concurrent [[Multiplexer.exchange]] calls over a
  *     [[MemorySocket]], each response decoded, as `readMany` does without the `cql` layer.
  *   - `exchangeOne`: one call at a time.
  *   - `session`: [[DriverBench.Concurrency]] concurrent `option` calls of the prepared `SELECT v
  *     FROM kv WHERE id = ?`, through a `Session` over the same multiplexer, as `readMany` does on
  *     one node: binding the id, the request, decoding the row to a `String`. Unlike `readMany` it
  *     has no cluster layer (query plan, pools, retries), since the session runs on one connection.
  *   - `sessionOne`: one call at a time.
  *
  * The other end answers every request on its own thread: PREPARE with the statement of `kv`,
  * anything else with the same RESULT Rows: no metadata (the request skips it) and one
  * 100-character `text` cell, like a row of `kv`. Its work (reading the requests, writing the
  * responses) uses that thread, not the client's runtime.
  */
@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.Throughput))
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 5, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1, jvmArgsAppend = Array("-Xms1g", "-Xmx1g"))
class ReadPathBench:

  private var responses: ByteVector                = uninitialized
  private var mux: Multiplexer[IO]                 = uninitialized
  private var read: PreparedQuery[IO, Int, String] = uninitialized
  private var release: IO[Unit]                    = uninitialized
  private var server: ExecutionContext             = uninitialized
  private var shutdown: () => Unit                 = uninitialized

  private val batch: List[Request] = List.fill(DriverBench.Concurrency)(ReadPathBench.request)
  private val ids: List[Int]       = List.range(0, DriverBench.Concurrency)

  @Setup(Level.Trial)
  def setup(): Unit =
    val executor = Executors.newSingleThreadExecutor { task =>
      val thread = new Thread(task, "memory-server")
      thread.setDaemon(true)
      thread
    }
    server = ExecutionContext.fromExecutorService(executor)
    shutdown = () => executor.shutdownNow(): Unit
    responses = ReadPathBench.served(DriverBench.Concurrency).unsafeRunSync()
    val (connected, close) =
      ReadPathBench
        .connected(server)
        .flatMap(mux => ReadPathBench.prepared(mux).tupleLeft(mux))
        .allocated
        .unsafeRunSync()
    mux = connected._1
    read = connected._2
    release = close

  @TearDown(Level.Trial)
  def tearDown(): Unit =
    release.unsafeRunSync()
    shutdown()

  @Benchmark
  @OperationsPerInvocation(DriverBench.Concurrency)
  def incoming(): Long =
    MemorySocket
      .preloaded(responses)
      .flatMap(FrameTransport[IO](_))
      .flatMap(_.incoming.compile.count)
      .unsafeRunSync()

  @Benchmark
  @OperationsPerInvocation(DriverBench.Concurrency)
  def exchange(): Int =
    batch.parTraverse(mux.exchange(_, ProtocolVersion.V5)).map(_.size).unsafeRunSync()

  @Benchmark
  def exchangeOne(): FrameBody[Response] =
    mux.exchange(ReadPathBench.request, ProtocolVersion.V5).unsafeRunSync()

  @Benchmark
  @OperationsPerInvocation(DriverBench.Concurrency)
  def session(): Long =
    ids.parTraverse(read.option).map(_.flatten.map(_.length.toLong).sum).unsafeRunSync()

  @Benchmark
  def sessionOne(): Option[String] = read.option(42).unsafeRunSync()

object ReadPathBench:

  /** An EXECUTE of a prepared `SELECT v FROM kv WHERE id = ?`, skipping the result metadata. */
  val request: Request = Request.Execute(
    ByteVector.fill(16)(1),
    Some(ByteVector.fill(16)(2)),
    QueryParameters(
      Consistency.LocalOne,
      QueryValues.Positional(List(Value.Present(ByteVector.fromInt(42)))),
      skipMetadata = true,
      pageSize = Some(5000)
    )
  )

  /** The statement `session` runs, as `readMany` prepares it. */
  val kvRead: Query[Int, String] = cql"SELECT v FROM kv WHERE id = $int".query(text)

  /** The body of the answer to [[request]]: one row of one 100-character `text` cell. */
  private val rowsBody: ByteVector =
    attempt(
      Messages.encodeResponse(
        ProtocolVersion.V5,
        Response.Result(
          ResultBody.Rows(
            RowsMetadata(1, None, None),
            Vector(Vector(Some(ByteVector.view(("v" * 100).getBytes("UTF-8")))))
          )
        )
      )
    )

  private def rows(stream: Short): Envelope =
    Envelope(ProtocolVersion.V5, Direction.Response, Flags.empty, stream, Opcode.Result, rowsBody)

  /** The answer to a PREPARE of [[kvRead]]: the ids of [[request]] and the columns of `kv`. */
  private val preparedBody: ByteVector =
    def column(name: String, dataType: DataType) = ColumnSpec(Schema.Keyspace, "kv", name, dataType)
    attempt(
      Messages.encodeResponse(
        ProtocolVersion.V5,
        Response.Result(
          ResultBody.Prepared(
            ByteVector.fill(16)(1),
            Some(ByteVector.fill(16)(2)),
            PreparedMetadata(List(0), List(column("id", DataType.Int))),
            RowsMetadata(1, None, Some(List(column("v", DataType.Varchar))))
          )
        )
      )
    )

  private def prepared(stream: Short): Envelope =
    Envelope(
      ProtocolVersion.V5,
      Direction.Response,
      Flags.empty,
      stream,
      Opcode.Result,
      preparedBody
    )

  private def ready(stream: Short): Envelope =
    attempt(
      Messages.responseEnvelope(ProtocolVersion.V5, stream, FrameBody[Response](Response.Ready))
    )

  /** What a node writes on a v5 connection for READY and then `count` answers to [[request]]: READY
    * bare, then the answers in one segment.
    */
  def served(count: Int): IO[ByteVector] =
    for
      pair <- MemorySocket.pair(readSize = Int.MaxValue)
      (client, node) = pair
      transport <- FrameTransport[IO](node)
      _         <- transport.write(Chunk(ready(0)))
      _         <- transport.write(Chunk.from((1 to count).map(i => rows(i.toShort))))
      bytes     <- client.read(Int.MaxValue)
    yield bytes.fold(ByteVector.empty)(_.toByteVector)

  /** A multiplexer over a [[MemorySocket]] whose other end, on `server`, answers STARTUP with
    * READY, PREPARE with the statement of [[kvRead]] and anything else with the RESULT of
    * [[request]], each batch of requests read in one write. The v5 handshake is done.
    */
  def connected(server: ExecutionContext): Resource[IO, Multiplexer[IO]] =
    for
      pair <- Resource.eval(MemorySocket.pair())
      (client, node) = pair
      nodeTransport <- Resource.eval(FrameTransport[IO](node))
      _             <- answering(nodeTransport).evalOn(server).background
      transport     <- Resource.eval(FrameTransport[IO](client))
      mux           <- Multiplexer[IO](transport, MemorySocket.Address, 30.seconds, 2048, 256)
      _             <- Resource.eval(
        mux.exchange(Request.Startup(Map("CQL_VERSION" -> "3.0.0")), ProtocolVersion.V5)
      )
    yield mux

  private def answering(transport: FrameTransport[IO]): IO[Unit] =
    transport.incoming.chunks
      .evalMap { requests =>
        transport.write(requests.map { request =>
          request.opcode match
            case Opcode.Startup => ready(request.stream)
            case Opcode.Prepare => prepared(request.stream)
            case _              => rows(request.stream)
        })
      }
      .compile
      .drain

  /** [[kvRead]], prepared by a session with the default config on `mux`. */
  def prepared(mux: Multiplexer[IO]): Resource[IO, PreparedQuery[IO, Int, String]] =
    Session.fromConnection(MemoryConnection(mux)).evalMap(_.prepare(kvRead))

  /** What `Connection.open` makes of `mux` after a v5 handshake without compression, with no
    * heartbeat.
    */
  private final class MemoryConnection(mux: Multiplexer[IO]) extends Connection[IO]:
    def remote: SocketAddress[IpAddress]     = MemorySocket.Address
    def version: ProtocolVersion             = ProtocolVersion.V5
    def supported: Map[String, List[String]] = Map.empty
    def compression: Option[Compression]     = None

    def send(request: Request, options: RequestOptions): IO[FrameBody[Response]] =
      mux.exchange(request, version, options)

    def ask(request: Request, options: RequestOptions): IO[Response] =
      askFrame(request, options).map(_.message)

    def askFrame(request: Request, options: RequestOptions): IO[FrameBody[Response]] =
      send(request, options).flatTap { frame =>
        frame.message match
          case Response.Error(error) => IO.raiseError(CassandraError(remote, error, None))
          case _                     => IO.unit
      }

    def events: Stream[IO, EventBody]                          = mux.events
    def eventSubscription: Resource[IO, Stream[IO, EventBody]] = mux.eventSubscription
    def closed: IO[Option[Throwable]]                          = mux.closed
    def inFlight: IO[Int]                                      = mux.inFlight

  private def attempt[A](result: Attempt[A]): A =
    result.fold(err => throw new IllegalStateException(err.messageWithContext), identity)
