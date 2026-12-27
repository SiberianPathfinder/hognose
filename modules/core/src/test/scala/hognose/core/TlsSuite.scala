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
import com.comcast.ip4s.*
import fs2.io.net.Network
import fs2.io.net.tls.TLSContext
import hognose.core.testkit.{MockPeer, MockServer}
import hognose.protocol.{Consistency, ProtocolVersion}
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.message.{QueryParameters, Request, Response, ResultBody}

import scala.concurrent.duration.*

/** TLS against [[MockServer.tls]] with the certificates of `src/test/resources/tls` (see its
  * README): trust, hostname verification by SNI for names and by IP SAN for addresses, and the
  * check happening before STARTUP.
  */
class TlsSuite extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 60.seconds

  private val password = "changeit".toCharArray

  private def context(store: String): IO[TLSContext[IO]] =
    Network[IO].tlsContext.fromKeyStoreResource(s"tls/$store", password, password)

  private val query = Request.Query("SELECT * FROM ks.t", QueryParameters(Consistency.One))

  private val answer: Response = Response.Result(ResultBody.SetKeyspace("ks"))

  private def config(
      tls: TlsConfig[IO],
      version: ProtocolVersion = V5,
      compression: Option[Compression] = None
  ) =
    ConnectionConfig[IO](
      protocolVersion = Some(version),
      connectTimeout = 5.seconds,
      requestTimeout = 5.seconds,
      heartbeatInterval = None,
      compression = compression,
      tls = Some(tls)
    )

  /** The server's handshake, then one QUERY answered. */
  private def serve(peer: MockPeer): IO[Unit] =
    peer.handshake(compression = List(Compression.lz4)) *> peer.nextRequest().flatMap { received =>
      peer.respond(received, answer)
    }

  /** A server with the key of `serverStore`, and the client's result for `address` (built from the
    * server's port) under `tls`.
    */
  private def attempt(serverStore: String, tls: TLSContext[IO] => TlsConfig[IO])(
      address: Port => SocketAddress[Host],
      settings: TlsConfig[IO] => ConnectionConfig[IO] = config(_)
  ): IO[Either[Throwable, Response]] =
    (context(serverStore), context("truststore.p12")).flatMapN { (server, client) =>
      MockServer.tls(server).use { mock =>
        mock.nextPeer().flatMap(serve).attempt.background.use { _ =>
          Connection
            .open[IO](address(mock.address.port), settings(tls(client)))
            .use(_.ask(query))
            .attempt
        }
      }
    }

  private def byIp(port: Port): SocketAddress[Host]   = SocketAddress(ip"127.0.0.1", port)
  private def byName(port: Port): SocketAddress[Host] = SocketAddress(host"localhost", port)

  for
    version     <- List(V4, V5)
    compression <- List(None, Some(Compression.lz4))
  do
    test(s"$version${compression.fold("")(c => s" with ${c.name}")}: requests run over TLS") {
      attempt("server.p12", TlsConfig(_))(byIp, config(_, version, compression))
        .map(result => assertEquals(result, Right(answer)))
    }

  test("an IP address listed in the certificate's SAN passes verification") {
    attempt("server.p12", TlsConfig(_))(byIp).map(result => assertEquals(result, Right(answer)))
  }

  test("a host name is verified through SNI") {
    attempt("server.p12", TlsConfig(_))(byName).map(result => assertEquals(result, Right(answer)))
  }

  test("a certificate outside the trust store fails the handshake") {
    attempt("untrusted.p12", TlsConfig(_))(byIp).map {
      case Left(TlsHandshakeFailed(_, _)) => ()
      case other                          => fail(s"expected TlsHandshakeFailed, got $other")
    }
  }

  test("a trusted certificate for another IP fails before STARTUP") {
    (context("other.p12"), context("truststore.p12")).flatMapN { (server, client) =>
      MockServer.tls(server).use { mock =>
        val serverSide =
          mock.nextPeer().flatMap { peer =>
            for
              options <- peer.nextRequest()
              _       <- peer.respond(options, Response.Supported(Map.empty))
              next    <- peer.nextRequest().attempt
            yield (options.request, next.map(_.request))
          }
        val clientSide =
          Connection.open[IO](byIp(mock.address.port), config(TlsConfig(client))).use_.attempt
        (serverSide, clientSide).parTupled.map { case ((first, next), result) =>
          assertEquals(first, Request.Options)
          assert(next.isLeft, s"the client must not send anything after OPTIONS, sent $next")
          result match
            case Left(TlsIdentityMismatch(_, names)) =>
              assertEquals(names.toSet, Set("IP:10.9.9.9", "DNS:other.example"))
            case other => fail(s"expected TlsIdentityMismatch, got $other")
        }
      }
    }
  }

  test("a trusted certificate for another host name fails the handshake") {
    attempt("other.p12", TlsConfig(_))(byName).map {
      case Left(TlsHandshakeFailed(_, _)) => ()
      case other                          => fail(s"expected TlsHandshakeFailed, got $other")
    }
  }

  test("without hostname verification only the trust chain is checked") {
    attempt("other.p12", TlsConfig(_, verifyHostname = false))(byIp)
      .map(result => assertEquals(result, Right(answer)))
  }
