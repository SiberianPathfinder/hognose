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

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import com.comcast.ip4s.*
import scodec.bits.*
import hognose.core.testkit.{MockPeer, MockServer, Received}
import hognose.protocol.{Consistency, ProtocolVersion}
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.message.{
  ErrorBody,
  ErrorKind,
  EventBody,
  EventType,
  QueryParameters,
  Request,
  Response,
  ResultBody,
  TopologyChangeType
}

import scala.concurrent.duration.*

/** The connection layer against [[MockServer]]: version negotiation, SASL, requests and errors,
  * heartbeat, timeouts, release, and events.
  */
class ConnectionSuite extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 60.seconds

  /** Upper bound of every test body, so that a hang in the connection fails the test. */
  private val guard: FiniteDuration = 30.seconds

  private val cql: String = "SELECT * FROM ks.t"

  private val plainOptions: Map[String, List[String]] =
    Map("CQL_VERSION" -> List("3.4.7"), "COMPRESSION" -> Nil)

  private val passwordAuthenticator: String = "org.apache.cassandra.auth.PasswordAuthenticator"

  private val plainToken: ByteVector =
    hex"00" ++ ByteVector("cassandra".getBytes("UTF-8")) ++ hex"00" ++
      ByteVector("secret".getBytes("UTF-8"))

  private val event: EventBody =
    EventBody.TopologyChange(
      TopologyChangeType.NewNode,
      SocketAddress[IpAddress](ip"10.0.0.1", port"9042")
    )

  private val result: Response = Response.Result(ResultBody.SetKeyspace("ks"))

  /** A custom authenticator: sends `01`, answers one challenge with `02`. */
  private val custom: Authenticator[IO] = new Authenticator[IO]:
    def session(serverAuthenticator: String): IO[AuthSession[IO]] =
      IO.pure(new AuthSession[IO]:
        def initialResponse: IO[Option[ByteVector]] = IO.pure(Some(hex"01"))
        def evaluateChallenge(challenge: Option[ByteVector]): IO[Option[ByteVector]] =
          IO.pure(Some(hex"02"))
        def onSuccess(token: Option[ByteVector]): IO[Unit] = IO.unit)

  private def config(
      protocolVersion: Option[ProtocolVersion] = None,
      authenticator: Option[Authenticator[IO]] = None,
      requestTimeout: FiniteDuration = 2.seconds,
      heartbeat: Option[FiniteDuration] = None
  ): ConnectionConfig[IO] =
    ConnectionConfig[IO](
      protocolVersion = protocolVersion,
      authenticator = authenticator,
      connectTimeout = 2.seconds,
      requestTimeout = requestTimeout,
      heartbeatInterval = heartbeat
    )

  private def open(server: MockServer, config: ConnectionConfig[IO]): Resource[IO, Connection[IO]] =
    Connection.open[IO](server.address, config)

  /** Runs `body` with a fresh server, bounded by [[guard]]. */
  private def run[A](body: MockServer => IO[A]): IO[Unit] =
    MockServer.resource.use(body).void.timeout(guard)

  /** Runs the server side next to the client side; both must finish. */
  private def both[A](server: IO[Unit])(client: IO[A]): IO[A] =
    (server, client).parTupled.map(_._2)

  private def fail[A](message: String): IO[A] =
    IO.raiseError(new IllegalStateException(message))

  /** Runs `pf` on the request, or fails naming what was expected instead. */
  private def expect[A](received: Received, expected: String)(
      pf: PartialFunction[Request, IO[A]]
  ): IO[A] =
    pf.applyOrElse(
      received.request,
      (other: Request) => fail[A](s"expected $expected, got ${other.opcode}")
    )

  private def query(text: String): Request =
    Request.Query(text, QueryParameters(Consistency.One))

  /** Answers OPTIONS with `options`. */
  private def answerOptions(
      peer: MockPeer,
      options: Map[String, List[String]] = plainOptions
  ): IO[Unit] =
    peer.nextRequest().flatMap { received =>
      expect(received, "OPTIONS") { case Request.Options =>
        peer.respond(received, Response.Supported(options))
      }
    }

  /** A v4 server that answers OPTIONS and then STARTUP with AUTHENTICATE. */
  private def authenticateAt(peer: MockPeer, authenticator: String): IO[Unit] =
    answerOptions(peer) >> peer.nextRequest().flatMap { received =>
      expect(received, "STARTUP") { case Request.Startup(_) =>
        peer.respond(received, Response.Authenticate(authenticator))
      }
    }

  /** The next AUTH_RESPONSE, with its token. */
  private def nextToken(peer: MockPeer): IO[(Received, Option[ByteVector])] =
    peer.nextRequest().flatMap { received =>
      expect(received, "AUTH_RESPONSE") { case Request.AuthResponse(token) =>
        IO.pure(received -> token)
      }
    }

  /** Answers the next QUERY with `response`. */
  private def answerQuery(peer: MockPeer, response: Response): IO[Unit] =
    peer.nextRequest().flatMap { received =>
      expect(received, "QUERY") { case Request.Query(_, _) =>
        peer.respond(received, response)
      }
    }

  // ---- 1. negotiation -----------------------------------------------------------------------

  test("negotiation: v5 when the server lists v4 and v5, with framing on"):
    run { server =>
      val serverSide = server.nextPeer().flatMap { peer =>
        peer.handshake().flatMap { version =>
          peer.isFramed.map(framed => assertEquals((version, framed), (V5, true)))
        }
      }
      both(serverSide)(open(server, config()).use(conn => IO(assertEquals(conn.version, V5))))
    }

  test("negotiation: v4 when the server lists only v4"):
    run { server =>
      val serverSide = server.nextPeer().flatMap(_.handshake(supported = List(V4)))
      both(serverSide.void)(open(server, config()).use(conn => IO(assertEquals(conn.version, V4))))
    }

  test("negotiation: v4 when the server lists no PROTOCOL_VERSIONS"):
    run { server =>
      val serverSide = server.nextPeer().flatMap(_.handshake(advertiseVersions = false))
      both(serverSide.void)(open(server, config()).use(conn => IO(assertEquals(conn.version, V4))))
    }

  test("negotiation: a pinned v4 is used even when the server speaks v5"):
    run { server =>
      val serverSide = server.nextPeer().flatMap(_.handshake())
      both(serverSide.void)(
        open(server, config(protocolVersion = Some(V4))).use(conn =>
          IO(assertEquals(conn.version, V4))
        )
      )
    }

  // ---- 2. fallback --------------------------------------------------------------------------

  test("fallback: a server that refuses STARTUP v5 gets a second connection on v4"):
    run { server =>
      // advertises v5, then refuses it; the second connection is a v4-only server
      val first = server.nextPeer().flatMap { peer =>
        peer.handshakeAdvertising(advertised = List(V4, V5), accepted = List(V4)).attempt.void
      }
      val second     = server.nextPeer().flatMap(_.handshake(supported = List(V4)))
      val serverSide = first >> second.flatMap(version => IO(assertEquals(version, V4)))
      both(serverSide)(open(server, config()).use(conn => IO(assertEquals(conn.version, V4))))
    }

  test(
    "fallback: a pinned v5 fails with UnsupportedProtocolVersion and tries no second connection"
  ):
    run { server =>
      val first = server.nextPeer().flatMap { peer =>
        peer.handshakeAdvertising(advertised = List(V4, V5), accepted = List(V4)).attempt.void
      }
      val serverSide = first >> server.nextPeer(500.millis).attempt.flatMap { again =>
        IO(assert(again.isLeft, "a second connection was attempted"))
      }
      val client = interceptIO[UnsupportedProtocolVersion](
        open(server, config(protocolVersion = Some(V5))).use(_ => IO.unit)
      ).map(error => assertEquals(error.requested, V5))
      both(serverSide)(client)
    }

  // ---- 3. authentication --------------------------------------------------------------------

  test("auth: PLAIN sends NUL user NUL password, then the connection is usable"):
    run { server =>
      val serverSide = server.nextPeer().flatMap { peer =>
        authenticateAt(peer, passwordAuthenticator) >> nextToken(peer).flatMap {
          case (received, token) =>
            IO(assertEquals(token, Some(plainToken))) >>
              peer.respond(received, Response.AuthSuccess(None)) >>
              answerQuery(peer, result)
        }
      }
      val client = open(
        server,
        config(authenticator = Some(Authenticator.plainText[IO]("cassandra", "secret")))
      )
        .use(conn => conn.ask(query(cql)))
        .map(response => assertEquals(response, result))
      both(serverSide)(client)
    }

  test("auth: a challenge answered by PLAIN fails with AuthenticationFailed"):
    run { server =>
      val serverSide = server.nextPeer().flatMap { peer =>
        authenticateAt(peer, passwordAuthenticator) >> nextToken(peer).flatMap {
          case (received, _) => peer.respond(received, Response.AuthChallenge(Some(hex"01")))
        }
      }
      val client = interceptIO[AuthenticationFailed](
        open(
          server,
          config(authenticator = Some(Authenticator.plainText[IO]("cassandra", "secret")))
        )
          .use(_ => IO.unit)
      ).void
      both(serverSide)(client)
    }

  test("auth: a server ERROR is an AuthenticationFailed that carries its message"):
    run { server =>
      val serverSide = server.nextPeer().flatMap { peer =>
        authenticateAt(peer, passwordAuthenticator) >> nextToken(peer).flatMap {
          case (received, _) =>
            peer.respond(
              received,
              Response.Error(ErrorBody(ErrorKind.AuthenticationError, "Bad credentials"))
            )
        }
      }
      val client = interceptIO[AuthenticationFailed](
        open(
          server,
          config(authenticator = Some(Authenticator.plainText[IO]("cassandra", "wrong")))
        )
          .use(_ => IO.unit)
      ).map(error => assert(error.getMessage.contains("Bad credentials"), error.getMessage))
      both(serverSide)(client)
    }

  test("auth: AUTHENTICATE without an authenticator configured is an AuthenticationFailed"):
    run { server =>
      val serverSide = server.nextPeer().flatMap(authenticateAt(_, passwordAuthenticator))
      val client     = interceptIO[AuthenticationFailed](
        open(server, config()).use(_ => IO.unit)
      ).void
      both(serverSide)(client)
    }

  test("auth: a custom authenticator answers one challenge and the connection works"):
    run { server =>
      val serverSide = server.nextPeer().flatMap { peer =>
        authenticateAt(peer, "com.example.Custom") >> nextToken(peer).flatMap {
          case (received, token) =>
            IO(assertEquals(token, Some(hex"01"))) >>
              peer.respond(received, Response.AuthChallenge(Some(hex"aa"))) >>
              nextToken(peer).flatMap { case (again, answer) =>
                IO(assertEquals(answer, Some(hex"02"))) >>
                  peer.respond(again, Response.AuthSuccess(None)) >>
                  answerQuery(peer, result)
              }
        }
      }
      val client = open(server, config(authenticator = Some(custom)))
        .use(conn => conn.ask(query(cql)))
        .map(response => assertEquals(response, result))
      both(serverSide)(client)
    }

  // ---- 4. ask and send ----------------------------------------------------------------------

  test("ask raises CassandraError carrying the statement; send returns the ERROR as a value"):
    run { server =>
      val failure    = Response.Error(ErrorBody(ErrorKind.SyntaxError, "no viable alternative"))
      val serverSide = server.nextPeer().flatMap { peer =>
        peer.handshake() >> answerQuery(peer, failure) >> answerQuery(peer, failure)
      }
      val client = open(server, config()).use { conn =>
        for
          error <- interceptIO[CassandraError](conn.ask(query(cql)))
          _ = assertEquals(error.kind, ErrorKind.SyntaxError)
          _ = assertEquals(error.statement, Some(cql))
          frame <- conn.send(query(cql))
          _ = assertEquals(frame.message, failure)
        yield ()
      }
      both(serverSide)(client)
    }

  // ---- 5. heartbeat -------------------------------------------------------------------------

  test("heartbeat: an idle connection sends OPTIONS, and answering keeps it open"):
    run { server =>
      IO.ref(0).flatMap { answered =>
        def answerForever(peer: MockPeer): IO[Unit] =
          peer.nextRequest().flatMap { received =>
            expect(received, "OPTIONS") { case Request.Options =>
              peer.respond(received, Response.Supported(plainOptions)) >> answered.update(_ + 1)
            } >> answerForever(peer)
          }
        val serverSide = server.nextPeer().flatMap { peer =>
          peer.handshake() >> answerForever(peer).attempt.void
        }
        val client = open(server, config(heartbeat = Some(300.millis))).use { conn =>
          IO.race(conn.closed, IO.sleep(1.second))
            .flatMap(outcome => answered.get.map(n => (outcome, n)))
        }
        both(serverSide)(client).flatMap { case (outcome, count) =>
          IO {
            assert(outcome.isRight, s"the connection closed: $outcome")
            assert(count >= 2, s"only $count heartbeats were answered")
          }
        }
      }
    }

  test("heartbeat: OPTIONS goes out one interval after the last read, not up to two"):
    // the query is answered half an interval after the timer starts: checking only every
    // interval would skip the first check (idle for half) and ping at 1.5 intervals after it
    val interval = 1.second
    run { server =>
      val serverSide = server.nextPeer().flatMap { peer =>
        peer.handshake() >> peer
          .nextRequest()
          .flatMap { received =>
            expect(received, "QUERY") { case Request.Query(_, _) =>
              peer.respond(received, result) >> IO.monotonic
            }
          }
          .flatMap { answeredAt =>
            peer.nextRequest().flatMap { received =>
              expect(received, "OPTIONS") { case Request.Options =>
                IO.monotonic.map(_ - answeredAt) <*
                  peer.respond(received, Response.Supported(plainOptions))
              }
            }
          }
      }
      val client = open(server, config(heartbeat = Some(interval))).use { conn =>
        IO.sleep(interval / 2) >> conn.ask(query(cql)) >> IO.sleep(interval * 2)
      }
      (serverSide, client).parTupled.flatMap { (gap, _) =>
        IO(assert(gap >= interval * 9 / 10 && gap < interval * 13 / 10, s"OPTIONS after $gap"))
      }
    }

  test("heartbeat: an unanswered OPTIONS closes the connection with HeartbeatFailed"):
    run { server =>
      val serverSide = server.nextPeer().flatMap { peer =>
        peer.handshake() >> peer.nextRequest().flatMap { received =>
          expect(received, "OPTIONS")({ case Request.Options => IO.unit })
        }
      }
      val client = open(server, config(requestTimeout = 300.millis, heartbeat = Some(300.millis)))
        .use(conn => conn.closed.timeout(5.seconds))
        .flatMap { cause =>
          IO(
            assert(
              cause.exists {
                case _: HeartbeatFailed => true
                case _                  => false
              },
              s"expected HeartbeatFailed, got $cause"
            )
          )
        }
      both(serverSide)(client)
    }

  test("heartbeat: active traffic suppresses heartbeats"):
    run { server =>
      val serverSide = server.nextPeer().flatMap { peer =>
        peer.handshake() >> (1 to 10).toList.traverse_ { _ =>
          answerQuery(peer, result)
        }
      }
      val client = open(server, config(heartbeat = Some(500.millis))).use { conn =>
        (1 to 10).toList.traverse_(_ => conn.ask(query(cql)) >> IO.sleep(100.millis))
      }
      both(serverSide)(client)
    }

  // ---- 6. timeouts and failures to connect --------------------------------------------------

  test("timeouts: a server that never answers OPTIONS fails open with RequestTimeout in time"):
    run { server =>
      val serverSide = server.nextPeer().void
      val client     = for
        start <- IO.monotonic
        _     <- interceptIO[RequestTimeout](open(server, config()).use(_ => IO.unit))
        end   <- IO.monotonic
        _ = assert(end - start < 4.seconds, s"open took ${end - start}")
      yield ()
      both(serverSide)(client)
    }

  test("timeouts: connecting to a closed port fails and releases everything"):
    MockServer.resource
      .use(server => IO.pure(server.address))
      .flatMap { address =>
        Connection.open[IO](address, config()).use(_ => IO.unit).attempt.map { outcome =>
          assert(outcome.isLeft, s"connecting to a closed port succeeded: $outcome")
        }
      }
      .timeout(guard)

  // ---- 7. release ---------------------------------------------------------------------------

  test("release: closing the connection closes the socket"):
    run { server =>
      val serverSide = server.nextPeer().flatMap { peer =>
        peer.handshake() >> peer.nextRequest(5.seconds).attempt.flatMap { next =>
          IO(assert(next.isLeft, s"the client did not close: $next"))
        }
      }
      both(serverSide)(open(server, config()).use(_ => IO.unit))
    }

  // ---- 8. events ----------------------------------------------------------------------------

  test("events: a REGISTERed event arrives on Connection.events"):
    run { server =>
      val serverSide = server.nextPeer().flatMap { peer =>
        peer.handshake() >> peer.nextRequest().flatMap { received =>
          expect(received, "REGISTER") { case Request.Register(_) =>
            peer.respond(received, Response.Ready) >> peer.sendEvent(event, received.version)
          }
        }
      }
      val client =
        open(server, config()).flatMap(conn => conn.eventSubscription.map((conn, _))).use {
          case (conn, events) =>
            conn.ask(Request.Register(List(EventType.TopologyChange))).flatMap { response =>
              IO(assertEquals(response, Response.Ready)) >>
                events.take(1).compile.toList.map(seen => assertEquals(seen, List(event)))
            }
        }
      both(serverSide)(client)
    }
