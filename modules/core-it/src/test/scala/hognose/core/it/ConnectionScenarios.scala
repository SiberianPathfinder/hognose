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

package hognose.core.it

import cats.effect.IO
import cats.syntax.all.*
import munit.Location
import scodec.Codec
import scodec.bits.ByteVector
import hognose.core.{
  CassandraError,
  Compression,
  Connection,
  ConnectionClosed,
  ConnectionConfig,
  RequestTimeout
}
import hognose.core.net.RequestOptions
import hognose.protocol.{Consistency, ProtocolVersion, Value}
import hognose.protocol.it.{CassandraSuite, RawConnection}
import hognose.protocol.message.{
  ChangeType,
  ErrorKind,
  EventBody,
  EventType,
  QueryParameters,
  QueryValues,
  Request,
  Response,
  ResultBody,
  SchemaChange,
  SchemaTarget
}
import hognose.protocol.types.CqlCodecs

import scala.concurrent.duration.*

/** End-to-end scenarios of the connection layer, run against one Cassandra version.
  *
  * Scenarios 2 to 5 run twice: with the negotiated protocol version, and with v4 pinned. Scenario 2
  * also runs with `maxInFlight` 8, and scenarios 2 and 3 with lz4 compression. Every test opens its
  * own connection and works in its own keyspace, named after the test and the mode, so the tests do
  * not depend on each other.
  *
  * @param image
  *   the Docker image, e.g. `cassandra:4.1`.
  * @param version
  *   the Cassandra version, e.g. `4.1`.
  */
abstract class ConnectionScenarios(image: String, version: String)
    extends CassandraSuite(image, version):

  /** One connection setting that a scenario runs under. `key` names the test and the keyspace. */
  private final case class Mode(key: String, config: ConnectionConfig[IO])

  /** Every test is bounded by this, so a hung connection fails the test instead of the run. */
  private val Bound: FiniteDuration = 90.seconds

  /** The negotiated version, and v4 pinned. */
  private val Modes: List[Mode] = List(
    Mode("negotiated", ConnectionConfig[IO]()),
    Mode("v4", ConnectionConfig[IO](protocolVersion = Some(ProtocolVersion.V4)))
  )

  /** The same mode with at most 8 requests in flight, so that requests queue for stream ids. */
  private def withInFlight8(mode: Mode): Mode =
    Mode(s"${mode.key}_inflight8", mode.config.copy(maxInFlight = 8))

  /** The same mode with lz4 compression. */
  private def withLz4(mode: Mode): Mode =
    Mode(s"${mode.key}_lz4", mode.config.copy(compression = Some(Compression.lz4)))

  /** The same mode with a heartbeat every second. */
  private def withHeartbeat(mode: Mode): Mode =
    Mode(s"${mode.key}_heartbeat", mode.config.copy(heartbeatInterval = Some(1.second)))

  /** The keyspace of a test: unique per test and mode. */
  private def ksOf(base: String, mode: Mode): String = s"${base}_${mode.key}"

  private def bounded[A](io: IO[A]): IO[A] = io.timeout(Bound)

  /** Opens a connection over the container with `config`, runs `use`, and closes the connection. */
  private def withConnection[A](config: ConnectionConfig[IO])(
      use: Connection[IO] => IO[A]
  ): IO[A] =
    address.flatMap(a => Connection.open[IO](a, config).use(use))

  /** Registers `body` once per mode, each test with a fresh connection. */
  private def scenario(name: String, modes: List[Mode] = Modes)(
      body: (Mode, Connection[IO]) => IO[Unit]
  )(using Location): Unit =
    modes.foreach { mode =>
      test(s"[$version ${mode.key}] $name")(bounded(withConnection(mode.config)(body(mode, _))))
    }

  // ---- helpers -------------------------------------------------------------------------------

  private def query(cql: String, consistency: Consistency = Consistency.One): Request =
    Request.Query(cql, QueryParameters(consistency))

  /** Runs one statement; an ERROR fails with [[CassandraError]]. */
  private def run(c: Connection[IO], cql: String): IO[Response] =
    c.ask(query(cql))

  private def ddl(c: Connection[IO], cql: String): IO[Unit] =
    run(c, cql).void

  private def createKeyspace(c: Connection[IO], ks: String): IO[Unit] =
    ddl(
      c,
      s"CREATE KEYSPACE $ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"
    )

  private def encode[A](codec: Codec[A], value: A): IO[ByteVector] =
    RawConnection.attempt(codec.encode(value)).map(_.bytes)

  private def decode[A](codec: Codec[A], bytes: ByteVector): IO[A] =
    RawConnection.attempt(codec.complete.decodeValue(bytes.bits))

  private def present[A](codec: Codec[A], value: A): IO[Value] =
    encode(codec, value).map(Value.Present(_))

  private def prepare(c: Connection[IO], cql: String): IO[ResultBody.Prepared] =
    c.ask(Request.Prepare(cql)).flatMap {
      case Response.Result(prepared: ResultBody.Prepared) => IO.pure(prepared)
      case other => IO.raiseError(new AssertionError(s"PREPARE answered with $other"))
    }

  /** EXECUTE with the result metadata id of the PREPARE answer, which v5 requires and v4 forbids
    * when absent.
    */
  private def execute(
      c: Connection[IO],
      prepared: ResultBody.Prepared,
      values: List[Value]
  ): IO[Response] =
    c.ask(
      Request.Execute(
        prepared.id,
        prepared.resultMetadataId,
        QueryParameters(Consistency.One, QueryValues.Positional(values))
      )
    )

  /** The rows of a Rows result, with undecoded cells. */
  private def rowsOf(response: Response): IO[Vector[Vector[Option[ByteVector]]]] =
    response match
      case Response.Result(ResultBody.Rows(_, rows)) => IO.pure(rows)
      case other => IO.raiseError(new AssertionError(s"expected rows, got $other"))

  /** The text of the single cell of a one-row, one-column result. */
  private def singleText(response: Response): IO[String] =
    rowsOf(response).flatMap {
      case Vector(Vector(Some(cell))) => decode(CqlCodecs.text, cell)
      case other => IO.raiseError(new AssertionError(s"expected one text cell, got $other"))
    }

  private val WideRows: Int            = 100
  private val WideCell: Int            = 2048
  private def wideText(i: Int): String = s"row-$i-".padTo(WideCell, 'x')

  /** Creates `ks.wide` in the existing keyspace `ks` and fills partition 1 with 100 rows of 2 KiB
    * text: about 200 KiB per SELECT.
    */
  private def populateWide(c: Connection[IO], ks: String): IO[Unit] =
    for
      _      <- ddl(c, s"CREATE TABLE $ks.wide (k int, c int, v text, PRIMARY KEY (k, c))")
      insert <- prepare(c, s"INSERT INTO $ks.wide (k, c, v) VALUES (?, ?, ?)")
      _      <- (0 until WideRows).toList.traverse_ { i =>
        (
          present(CqlCodecs.int, 1),
          present(CqlCodecs.int, i),
          present(CqlCodecs.text, wideText(i))
        ).tupled
          .flatMap { case (k, ci, v) => execute(c, insert, List(k, ci, v)).void }
      }
    yield ()

  /** The texts of partition 1 of `ks.wide`, in clustering order. */
  private def wideTexts(c: Connection[IO], ks: String): IO[List[String]] =
    run(c, s"SELECT v FROM $ks.wide WHERE k = 1").flatMap(rowsOf).flatMap { rows =>
      rows.toList.traverse {
        case Vector(Some(cell)) => decode(CqlCodecs.text, cell)
        case other => IO.raiseError(new AssertionError(s"expected a text cell, got $other"))
      }
    }

  // ---- negotiation ---------------------------------------------------------------------------

  test(s"[$version] negotiation with the default config ends on v5") {
    bounded(withConnection(ConnectionConfig[IO]()) { c =>
      IO {
        assertEquals(c.version, ProtocolVersion.V5)
        assert(c.supported.contains("CQL_VERSION"), s"SUPPORTED: ${c.supported.keys.toList}")
      }
    })
  }

  test(s"[$version] v4 pinned ends on v4") {
    bounded(withConnection(ConnectionConfig[IO](protocolVersion = Some(ProtocolVersion.V4))) { c =>
      IO {
        assertEquals(c.version, ProtocolVersion.V4)
        assert(c.supported.contains("CQL_VERSION"), s"SUPPORTED: ${c.supported.keys.toList}")
      }
    })
  }

  test(s"[$version] lz4 is agreed in both protocol versions") {
    bounded(Modes.map(withLz4).traverse_ { mode =>
      withConnection(mode.config) { c =>
        IO {
          assert(c.supported.get("COMPRESSION").exists(_.contains("lz4")), s"${c.supported}")
          assertEquals(c.compression, Some(Compression.lz4), mode.key)
        }
      }
    })
  }

  // ---- 2. multiplexing ------------------------------------------------------------------------

  scenario(
    "200 concurrent INSERTs and 200 concurrent SELECTs share one connection",
    Modes.flatMap(mode => List(mode, withInFlight8(mode), withLz4(mode)))
  ) { (mode, c) =>
    val ks   = ksOf("mux", mode)
    val keys = (0 until 200).toList
    for
      _      <- createKeyspace(c, ks)
      _      <- ddl(c, s"CREATE TABLE $ks.kv (k int PRIMARY KEY, v text)")
      insert <- prepare(c, s"INSERT INTO $ks.kv (k, v) VALUES (?, ?)")
      select <- prepare(c, s"SELECT v FROM $ks.kv WHERE k = ?")
      _      <- keys.parTraverse_ { i =>
        (present(CqlCodecs.int, i), present(CqlCodecs.text, s"value-$i")).tupled.flatMap {
          case (k, v) =>
            execute(c, insert, List(k, v)).flatMap(response =>
              IO(assertEquals(response, Response.Result(ResultBody.Void)))
            )
        }
      }
      _ <- keys.parTraverse_ { i =>
        present(CqlCodecs.int, i)
          .flatMap(k => execute(c, select, List(k)))
          .flatMap(singleText)
          .flatMap(text => IO(assertEquals(text, s"value-$i", s"row $i")))
      }
    yield ()
  }

  // ---- 3. large payloads ----------------------------------------------------------------------

  scenario(
    "a 300 KiB EXECUTE reads back intact, and a 200 KiB SELECT comes back whole",
    Modes.flatMap(mode => List(mode, withLz4(mode)))
  ) { (mode, c) =>
    val ks   = ksOf("payload", mode)
    val blob = ByteVector.view(Array.tabulate[Byte](300 * 1024)(i => (i * 31 + i / 256).toByte))
    for
      _      <- createKeyspace(c, ks)
      _      <- ddl(c, s"CREATE TABLE $ks.blobs (k int PRIMARY KEY, b blob)")
      insert <- prepare(c, s"INSERT INTO $ks.blobs (k, b) VALUES (?, ?)")
      key    <- present(CqlCodecs.int, 1)
      _      <- execute(c, insert, List(key, Value.Present(blob)))
      select <- prepare(c, s"SELECT b FROM $ks.blobs WHERE k = ?")
      rows   <- execute(c, select, List(key)).flatMap(rowsOf)
      _      <- IO(assertEquals(rows, Vector(Vector(Some(blob)))))
      _      <- populateWide(c, ks)
      texts  <- wideTexts(c, ks)
      _      <- IO(assertEquals(texts, (0 until WideRows).toList.map(wideText)))
      _      <- IO(
        assert(texts.map(_.length).sum > 128 * 1024, "the SELECT did not exceed 128 KiB")
      )
    yield ()
  }

  // ---- 4. errors ------------------------------------------------------------------------------

  scenario("an ERROR fails ask with its kind and statement, and send returns it as a value") {
    (mode, c) =>
      val ks  = ksOf("errors", mode)
      val bad = "SELEC * FROM system.local"
      for
        _      <- createKeyspace(c, ks)
        _      <- ddl(c, s"CREATE TABLE $ks.kv (k int PRIMARY KEY, v text)")
        syntax <- interceptIO[CassandraError](c.ask(query(bad)))
        _      <- IO {
          assertEquals(syntax.kind, ErrorKind.SyntaxError)
          assertEquals(syntax.statement, Some(bad))
        }
        read <- interceptIO[CassandraError](
          c.ask(query(s"SELECT * FROM $ks.kv WHERE k = 1", Consistency.Two))
        )
        _     <- IO(assertEquals(read.kind, ErrorKind.Unavailable(Consistency.Two, 2, 1)))
        write <- interceptIO[CassandraError](
          c.ask(query(s"INSERT INTO $ks.kv (k, v) VALUES (1, 'a')", Consistency.Two))
        )
        _    <- IO(assertEquals(write.kind, ErrorKind.Unavailable(Consistency.Two, 2, 1)))
        sent <- c.send(query(bad))
        _    <- sent.message match {
          case Response.Error(error) => IO(assertEquals(error, syntax.error))
          case other                 => IO.raiseError(new AssertionError(s"send answered $other"))
        }
      yield ()
  }

  // ---- 5. events ------------------------------------------------------------------------------

  scenario(
    "a registered SCHEMA_CHANGE reaches the subscriber, for a CREATE TABLE on another connection"
  ) { (mode, observer) =>
    val ks       = ksOf("events", mode)
    val expected = EventBody.SchemaChanged(
      SchemaChange(ChangeType.Created, SchemaTarget.Table(ks, "watched"))
    )
    withConnection(mode.config) { writer =>
      for
        _     <- createKeyspace(writer, ks)
        found <- observer.eventSubscription.use { events =>
          for
            registered <- observer.ask(Request.Register(List(EventType.SchemaChange)))
            _          <- IO(assertEquals(registered, Response.Ready))
            _          <- ddl(writer, s"CREATE TABLE $ks.watched (k int PRIMARY KEY)")
            event      <- events.find(_ == expected).compile.last.timeout(30.seconds)
          yield event
        }
        _ <- IO(assertEquals(found, Some(expected)))
      yield ()
    }
  }

  // ---- 6. heartbeat ---------------------------------------------------------------------------

  scenario(
    "an idle connection with a 1 s heartbeat stays open and serves queries",
    Modes.map(withHeartbeat)
  ) { (_, c) =>
    for
      _      <- IO.sleep(3.seconds)
      closed <- c.closed.race(IO.sleep(200.millis))
      _      <- IO(assert(closed.isRight, s"the connection closed while idle: $closed"))
      rows   <- run(c, "SELECT release_version FROM system.local").flatMap(rowsOf)
      _      <- IO(assertEquals(rows.size, 1))
    yield ()
  }

  // ---- 7. closing -----------------------------------------------------------------------------

  test(s"[$version] closing returns promptly, and 20 connections open and close in sequence") {
    bounded {
      for
        closedConnection <- address.flatMap(a =>
          Connection.open[IO](a, ConnectionConfig[IO]()).use(c => IO.pure(c))
        )
        cause <- closedConnection.closed.timeout(5.seconds)
        _     <- IO(assertEquals(cause, None))
        _     <- interceptIO[ConnectionClosed](
          closedConnection.ask(query("SELECT release_version FROM system.local"))
        )
        _ <- (1 to 20).toList.traverse_ { _ =>
          withConnection(ConnectionConfig[IO]())(c =>
            run(c, "SELECT release_version FROM system.local").void
          )
        }
      yield ()
    }
  }

  // ---- 8. request timeout ---------------------------------------------------------------------

  scenario(
    "a request past a 1 ms timeout fails with RequestTimeout, and the connection keeps serving",
    Modes.map(withInFlight8)
  ) { (mode, c) =>
    val ks       = ksOf("timeouts", mode)
    val slow     = query(s"SELECT v FROM $ks.wide WHERE k = 1")
    val tiny     = RequestOptions(timeout = Some(1.millis))
    val expected = (0 until WideRows).toList.map(wideText)
    for
      _        <- createKeyspace(c, ks)
      _        <- populateWide(c, ks)
      outcomes <- (1 to 8).toList.parTraverse(_ => c.send(slow, tiny).attempt)
      _        <- outcomes.traverse_ {
        case Right(_)                   => IO.unit
        case Left(RequestTimeout(_, _)) => IO.unit
        case Left(other)                =>
          IO.raiseError(new AssertionError(s"expected success or RequestTimeout, got $other"))
      }
      // The eight ids may all be orphans now: the new requests get them back as the late
      // responses arrive, and every answer must still be the right one.
      answers <- (1 to 8).toList.parTraverse(_ => wideTexts(c, ks))
      _       <- answers.traverse_(texts => IO(assertEquals(texts, expected)))
    yield ()
  }

class Cassandra41Connection extends ConnectionScenarios("cassandra:4.1", "4.1")

class Cassandra50Connection extends ConnectionScenarios("cassandra:5.0", "5.0")
