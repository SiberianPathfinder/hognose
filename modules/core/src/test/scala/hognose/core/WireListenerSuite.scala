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

package hognose.core

import cats.effect.{IO, Ref}
import cats.syntax.all.*
import com.comcast.ip4s.*
import scodec.bits.*
import hognose.core.net.RequestOptions
import hognose.core.testkit.{MockPeer, MockServer}
import hognose.protocol.{Consistency, Value}
import hognose.protocol.ProtocolVersion.V4
import hognose.protocol.frame.{FrameBody, Opcode}
import hognose.protocol.message.*
import hognose.protocol.types.DataType

import java.util.Locale
import scala.concurrent.duration.*

/** What a [[WireListener]] receives from a connection against [[MockServer]]. */
class WireListenerSuite extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 60.seconds

  private val select = "SELECT * FROM ks.t WHERE id = ?"

  private val rows: Response = Response.Result(
    ResultBody.Rows(
      RowsMetadata(1, None, Some(List(ColumnSpec("ks", "t", "id", DataType.Int)))),
      Vector(Vector(Some(hex"00000001")), Vector(Some(hex"00000002")))
    )
  )

  private def query(values: List[Value] = Nil): Request =
    Request.Query(
      select,
      QueryParameters(Consistency.LocalQuorum, QueryValues.Positional(values), pageSize = Some(100))
    )

  private def recorder: IO[(Ref[IO, Vector[WireEvent]], WireListener[IO])] =
    Ref[IO].of(Vector.empty[WireEvent]).map(ref => (ref, WireListener[IO](e => ref.update(_ :+ e))))

  private def config(listener: WireListener[IO], auth: Option[Authenticator[IO]] = None) =
    ConnectionConfig[IO](
      protocolVersion = Some(V4),
      authenticator = auth,
      connectTimeout = 2.seconds,
      requestTimeout = 2.seconds,
      heartbeatInterval = None,
      wire = Some(listener)
    )

  /** The kind of each event, without its numbers, to compare sequences. */
  private def kinds(events: Vector[WireEvent]): Vector[String] = events.map {
    case WireEvent.Connecting(_, _)               => "connecting"
    case WireEvent.Connected(_, _, _, _)          => "connected"
    case WireEvent.Ready(_, version, compression) => s"ready $version ${compression.getOrElse("-")}"
    case WireEvent.Failed(_, _, _)                => "failed"
    case WireEvent.Sent(_, _, opcode, _, _)       => s"→ $opcode"
    case WireEvent.Received(_, _, opcode, _, _, _) => s"← $opcode"
    case WireEvent.Heartbeat(_, _)                 => "heartbeat"
    case WireEvent.TimedOut(_, _, _)               => "timed out"
    case WireEvent.Late(_, _, opcode, _)           => s"late $opcode"
    case WireEvent.ServerEvent(_, _)               => "event"
    case WireEvent.Closed(_, cause)                => s"closed ${cause.isDefined}"
  }

  private def answer(peer: MockPeer, response: Response): IO[Unit] =
    peer.nextRequest().flatMap(received => peer.respond(received, response))

  test("a connection reports connecting, the handshake, each request and response, and the close"):
    MockServer.resource.use { server =>
      recorder.flatMap { (events, listener) =>
        val serverSide =
          server.nextPeer().flatMap(peer => peer.handshake(List(V4)) *> answer(peer, rows))
        val client = Connection.open[IO](server.address, config(listener)).use(_.ask(query()))
        (serverSide, client).parTupled *> events.get.map { all =>
          assertEquals(
            kinds(all),
            Vector(
              "connecting",
              "connected",
              "→ Options",
              "← Supported",
              "→ Startup",
              "← Ready",
              "ready V4 -",
              "→ Query",
              "← Result",
              "closed false"
            )
          )
          assert(all.map(_.connection).distinct.size == 1, all)
          val lines = all.map(_.render)
          assert(lines.exists(_.contains(s"QUERY")), lines)
          assert(lines.exists(_.contains(s"$select LOCAL_QUORUM page=100")), lines)
          assert(lines.exists(_.contains("Rows 2 × 1 columns")), lines)
          assert(lines.exists(_.contains("CQL_VERSION=3.0.0")), lines)
        }
      }
    }

  test("a listener that throws does not harm the connection"):
    MockServer.resource.use { server =>
      val listener   = WireListener[IO](_ => throw new RuntimeException("listener"))
      val serverSide = server.nextPeer().flatMap { peer =>
        peer.handshake(List(V4)) *> answer(peer, rows) *> peer.nextRequest() *> peer.close
      }
      val client = Connection.open[IO](server.address, config(listener)).use { connection =>
        (connection.ask(query()), connection.ask(query()).attempt.timeout(1.second)).tupled
      }
      (serverSide, client).parTupled.map { case (_, (first, second)) =>
        assertEquals(first, rows)
        assert(second.left.exists(_.isInstanceOf[ConnectionClosed]), second)
      }
    }

  test("the password is never in an event, only the size of its token"):
    MockServer.resource.use { server =>
      recorder.flatMap { (events, listener) =>
        val serverSide = server.nextPeer().flatMap { peer =>
          answer(peer, Response.Supported(Map("CQL_VERSION" -> List("3.4.7")))) *>
            answer(
              peer,
              Response.Authenticate("org.apache.cassandra.auth.PasswordAuthenticator")
            ) *>
            answer(peer, Response.AuthSuccess(None))
        }
        val auth   = Authenticator.plainText[IO]("cassandra", "s3cr3t-pass")
        val client = Connection.open[IO](server.address, config(listener, Some(auth))).use_
        (serverSide, client).parTupled *> events.get.map { all =>
          val everything = all.map(e => s"${e.render} $e").mkString("\n")
          assert(!everything.contains("s3cr3t-pass"), everything)
          assert(
            !everything.contains(ByteVector("s3cr3t-pass".getBytes("UTF-8")).toHex),
            everything
          )
          assert(everything.contains("token <22 B hidden>"), everything)
        }
      }
    }

  test("bind values are sizes unless the listener asks for values"):
    val request = query(List(Value.Present(hex"0000002a"), Value.Null, Value.Unset))
    assert(WireText.request(request, values = false).endsWith("(4 B, null, unset)"))
    assert(WireText.request(request, values = true).endsWith("(0x0000002a, null, unset)"))
    val execute = Request.Execute(hex"cafe", None, QueryParameters(Consistency.One))
    assertEquals(WireText.request(execute, values = false), "id 0xcafe ONE")

  test("password literals in statements are hidden"):
    val text = WireText.request(
      Request.Prepare(
        "CREATE ROLE r WITH password\n= 'it''s s3cr3t' AND LOGIN = true; ALTER ROLE q WITH HASHED PASSWORD = '$2a$10$x"
      ),
      values = false
    )
    assertEquals(
      text,
      "CREATE ROLE r WITH password = '***' AND LOGIN = true; ALTER ROLE q WITH HASHED PASSWORD = '***'"
    )

  test("passwords without = or in $$ are hidden, also in the message of an error"):
    val long = "x" * 100000
    List(
      "CREATE USER bob WITH PASSWORD 's3cret' SUPERUSER" ->
        "CREATE USER bob WITH PASSWORD '***' SUPERUSER",
      "ALTER ROLE r WITH PASSWORD = $$it's\ns3cret$$ AND LOGIN = true" ->
        "ALTER ROLE r WITH PASSWORD = '***' AND LOGIN = true",
      s"CREATE USER bob WITH PASSWORD '$long'"        -> "CREATE USER bob WITH PASSWORD '***'",
      "SELECT password FROM users WHERE name = 'bob'" ->
        "SELECT password FROM users WHERE name = 'bob'"
    ).foreach((cql, hidden) => assertEquals(WireText.withoutPasswords(cql), hidden))
    val error = CassandraError(
      SocketAddress(ip"127.0.0.1", port"9042"),
      ErrorBody(ErrorKind.Invalid, "boom"),
      Some("CREATE USER bob WITH PASSWORD 's3cret'")
    )
    assert(!error.getMessage.contains("s3cret"), error.getMessage)

  /** Statements and what Cassandra 5.0 answers them: it quotes a piece of the statement. */
  private val quoted = List(
    "CREATE ROLE bob WITH PASSWORD = 's3cret' AND LOGIN = oops" ->
      "line 1:53 mismatched input 'oops' expecting BOOLEAN (...= 's3cret' AND LOGIN = [oops]...)",
    "CREATE ROLE bob WITH PASSWORD 's3cret'" ->
      "line 1:30 mismatched input 's3cret' expecting '=' (CREATE ROLE bob WITH PASSWORD ['s3cret]...)"
  )

  test("a syntax error that quotes a password keeps only its position"):
    quoted.foreach { (cql, message) =>
      val body  = ErrorBody(ErrorKind.SyntaxError, message)
      val error = CassandraError(SocketAddress(ip"127.0.0.1", port"9042"), body, Some(cql))
      val wire  = WireText.response(FrameBody(None, Nil, Map.empty, Response.Error(body)))
      List(error.getMessage, wire).foreach { text =>
        assert(!text.contains("s3cret"), text)
        assert(text.contains(message.takeWhile(_ != ' ') + " " + message.split(' ')(1)), text)
      }
      assertEquals(error.error.message, message)
    }

  test("other syntax errors keep the server's message in the exception"):
    val message = "line 1:7 no viable alternative at input 'FORM' (SELECT [FORM]...)"
    val error   = CassandraError(
      SocketAddress(ip"127.0.0.1", port"9042"),
      ErrorBody(ErrorKind.SyntaxError, message),
      Some("SELECT FORM t")
    )
    assert(error.getMessage.contains(message), error.getMessage)

  test("long statements are cut and whitespace is folded"):
    val text = WireText.request(
      Request.Prepare("SELECT\n  a,\n  b FROM t", Some("ks")),
      values = false
    )
    assertEquals(text, "SELECT a, b FROM t keyspace=ks")
    val long = WireText.request(Request.Prepare("x" * 3000), values = false)
    assert(long.endsWith("… (3000 chars)") && long.length < 2100, long)

  test("a request without a response times out, and its late response is reported as dropped"):
    MockServer.resource.use { server =>
      recorder.flatMap { (events, listener) =>
        val serverSide = server.nextPeer().flatMap { peer =>
          peer.handshake(List(V4)) *> peer.nextRequest().flatMap { received =>
            IO.sleep(400.millis) *> peer.respond(received, rows)
          }
        }
        val client = Connection.open[IO](server.address, config(listener)).use { conn =>
          conn.ask(query(), RequestOptions(timeout = Some(100.millis))).attempt *>
            events.get.map(kinds).iterateUntil(_.exists(_.startsWith("late"))).timeout(5.seconds)
        }
        (serverSide, client).parTupled.map { (_, seen) =>
          assert(seen.containsSlice(Vector("→ Query", "timed out", "late Result")), seen)
        }
      }
    }

  test("a heartbeat is one Heartbeat event, not OPTIONS and SUPPORTED"):
    MockServer.resource.use { server =>
      recorder.flatMap { (events, listener) =>
        def answerForever(peer: MockPeer): IO[Unit] =
          answer(peer, Response.Supported(Map("CQL_VERSION" -> List("3.4.7")))) >>
            answerForever(peer)
        val serverSide = server.nextPeer().flatMap { peer =>
          peer.handshake(List(V4)) >> answerForever(peer).attempt.void
        }
        val withHeartbeat = config(listener).copy(heartbeatInterval = Some(200.millis))
        val client        = Connection.open[IO](server.address, withHeartbeat).use { _ =>
          events.get
            .map(kinds)
            .iterateUntil(_.count(_ == "heartbeat") >= 2)
            .timeout(5.seconds)
        }
        IO.race(serverSide, client).flatMap {
          case Right(seen) =>
            IO {
              assertEquals(seen.count(_ == "→ Options"), 1, seen) // the handshake's only
              assertEquals(seen.count(_ == "← Supported"), 1, seen)
            }
          case Left(_) => IO(fail("the server stopped first"))
        } *> events.get.map { all =>
          val line = all.collectFirst { case e: WireEvent.Heartbeat => e.render }
          assert(line.exists(_.matches("#\\d+ heartbeat in \\d.*ms")), line)
        }
      }
    }

  test("server events are reported"):
    val event = EventBody.StatusChange(
      StatusChangeType.Down,
      SocketAddress[IpAddress](ip"10.0.0.2", port"9042")
    )
    MockServer.resource.use { server =>
      recorder.flatMap { (events, listener) =>
        val serverSide =
          server.nextPeer().flatMap(peer => peer.handshake(List(V4)) *> peer.sendEvent(event, V4))
        val client = Connection.open[IO](server.address, config(listener)).use { _ =>
          events.get
            .iterateUntil(_.exists(_.isInstanceOf[WireEvent.ServerEvent]))
            .timeout(5.seconds)
        }
        (serverSide, client).parTupled.map { (_, all) =>
          val line = all.collectFirst { case e: WireEvent.ServerEvent => e.render }
          assert(line.exists(_.contains("STATUS_CHANGE DOWN 10.0.0.2:9042")), line)
        }
      }
    }

  test("a refused connect is Failed, after Connecting"):
    MockServer.resource.use(server => IO.pure(server.address)).flatMap { closedAddress =>
      recorder.flatMap { (events, listener) =>
        Connection.open[IO](closedAddress, config(listener)).use_.attempt *> events.get.map { all =>
          assertEquals(kinds(all), Vector("connecting", "failed"))
        }
      }
    }

  test("a failing listener does not affect the connection"):
    val broken = WireListener[IO](_ => IO.raiseError(new RuntimeException("disk full")))
    MockServer.resource.use { server =>
      val serverSide =
        server.nextPeer().flatMap(peer => peer.handshake(List(V4)) *> answer(peer, rows))
      val client = Connection.open[IO](server.address, config(broken)).use(_.ask(query()))
      (serverSide, client).parTupled.map((_, response) => assertEquals(response, rows))
    }

  test("each connection has its own number"):
    MockServer.resource.use { server =>
      recorder.flatMap { (events, listener) =>
        val serverSide = server.nextPeer().flatMap(_.handshake(List(V4))).replicateA_(2)
        val client     = Connection.open[IO](server.address, config(listener)).use_.replicateA_(2)
        (serverSide, client).parTupled *> events.get.map { all =>
          assertEquals(all.map(_.connection).distinct.size, 2)
        }
      }
    }

  test("render: one line per event"):
    val remote = SocketAddress[IpAddress](ip"10.0.0.1", port"9042")
    assertEquals(
      WireEvent
        .Connected(7, remote, Some(SocketAddress[IpAddress](ip"10.0.0.9", port"51000")), tls = true)
        .render,
      "#7 connected to 10.0.0.1:9042 from 10.0.0.9:51000 (TLS)"
    )
    assertEquals(
      WireEvent.Received(7, 3, Opcode.Result, 120, 1500.micros, "Void").render,
      "#7 ← [3] RESULT 120 B in 1.50 ms: Void"
    )
    assertEquals(WireEvent.Heartbeat(7, 2500.micros).render, "#7 heartbeat in 2.50 ms")
    assertEquals(
      WireEvent.Closed(7, Some(new java.io.EOFException("gone"))).render,
      "#7 closed: EOFException: gone"
    )

  test("durations have a dot whatever the default locale"):
    val default = Locale.getDefault(Locale.Category.FORMAT)
    try
      Locale.setDefault(Locale.Category.FORMAT, Locale.forLanguageTag("ru-RU"))
      assertEquals(WireText.millis(3550.micros), "3.55 ms")
      assertEquals(WireText.millis(16.millis), "16 ms")
    finally Locale.setDefault(Locale.Category.FORMAT, default)
