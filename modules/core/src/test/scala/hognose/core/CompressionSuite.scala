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

import cats.effect.IO
import cats.syntax.all.*
import hognose.core.testkit.{MockPeer, MockServer}
import hognose.protocol.{Consistency, ProtocolVersion}
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.message.{QueryParameters, Request, Response, ResultBody}

import scala.concurrent.duration.*

/** Negotiating compression in the handshake, and compressed traffic against [[MockServer]]. */
class CompressionSuite extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 60.seconds

  private def config(version: ProtocolVersion, compression: Option[Compression]) =
    ConnectionConfig[IO](
      protocolVersion = Some(version),
      connectTimeout = 2.seconds,
      requestTimeout = 2.seconds,
      heartbeatInterval = None,
      compression = compression
    )

  /** Long and repetitive, so that it compresses; a v5 request of it spans several segments. */
  private val longText: String = "SELECT * FROM ks.t WHERE k = 'abcdefgh';" * 5000

  private val answer: Response = Response.Result(ResultBody.SetKeyspace("k" * 20000))

  /** Answers one QUERY with [[answer]] after checking its text. */
  private def answerQuery(peer: MockPeer): IO[Unit] =
    peer.nextRequest().flatMap { received =>
      received.request match
        case Request.Query(text, _) if text == longText => peer.respond(received, answer)
        case other => IO.raiseError(new IllegalStateException(s"unexpected $other"))
    }

  for version <- List(V4, V5) do
    test(s"$version: lz4 is agreed and large requests and responses travel compressed") {
      MockServer.resource.use { server =>
        val serverSide =
          server.nextPeer().flatMap { peer =>
            peer.handshake(compression = List(Compression.lz4)) *> answerQuery(peer)
          }
        val clientSide =
          Connection.open[IO](server.address, config(version, Some(Compression.lz4))).use {
            connection =>
              connection
                .ask(Request.Query(longText, QueryParameters(Consistency.One)))
                .map(response => (connection.compression, response))
          }
        (serverSide, clientSide).parTupled.map { case (_, (compression, response)) =>
          assertEquals(compression, Some(Compression.lz4))
          assertEquals(response, answer)
        }
      }
    }

  test("STARTUP names the compression when the server lists it") {
    MockServer.resource.use { server =>
      val serverSide =
        server.nextPeer().flatMap { peer =>
          for
            options <- peer.nextRequest()
            _       <- peer.respond(
              options,
              Response.Supported(Map("COMPRESSION" -> List("snappy", "lz4")))
            )
            startup <- peer.nextRequest()
          yield startup.request
        }
      val clientSide =
        Connection.open[IO](server.address, config(V4, Some(Compression.lz4))).use_.attempt
      (serverSide, clientSide).parTupled.map { case (startup, _) =>
        startup match
          case Request.Startup(options) => assertEquals(options.get("COMPRESSION"), Some("lz4"))
          case other                    => fail(s"expected STARTUP, got $other")
      }
    }
  }

  test("a server that does not list lz4 gets an uncompressed connection") {
    MockServer.resource.use { server =>
      val serverSide = server.nextPeer().flatMap(peer => peer.handshake() *> answerQuery(peer))
      val clientSide =
        Connection.open[IO](server.address, config(V5, Some(Compression.lz4))).use { connection =>
          connection
            .ask(Request.Query(longText, QueryParameters(Consistency.One)))
            .as(connection.compression)
        }
      (serverSide, clientSide).parTupled.map { case (_, compression) =>
        assertEquals(compression, None)
      }
    }
  }

  test("without compression configured, STARTUP asks for none even when the server lists lz4") {
    MockServer.resource.use { server =>
      val serverSide =
        server.nextPeer().flatMap { peer =>
          for
            options <- peer.nextRequest()
            _       <- peer.respond(options, Response.Supported(Map("COMPRESSION" -> List("lz4"))))
            startup <- peer.nextRequest()
            _       <- peer.respond(startup, Response.Ready)
          yield startup.request
        }
      val clientSide =
        Connection.open[IO](server.address, config(V4, None)).use(c => IO.pure(c.compression))
      (serverSide, clientSide).parTupled.map { case (startup, compression) =>
        assertEquals(compression, None)
        startup match
          case Request.Startup(options) => assertEquals(options.get("COMPRESSION"), None)
          case other                    => fail(s"expected STARTUP, got $other")
      }
    }
  }
