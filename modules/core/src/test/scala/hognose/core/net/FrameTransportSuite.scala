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

package hognose.core.net

import cats.effect.std.Queue
import cats.effect.{IO, Resource}
import cats.syntax.all.*
import com.comcast.ip4s.*
import fs2.io.net.{Network, Socket}
import fs2.Chunk
import munit.CatsEffectSuite
import scodec.Attempt
import scodec.bits.ByteVector
import hognose.core.testkit.{MockPeer, MockServer}
import hognose.protocol.{Consistency, ProtocolException, ProtocolVersion}
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.frame.{Envelope, FrameBody, Opcode, Segment}
import hognose.protocol.message.{Messages, QueryParameters, Request, Response, ResultBody}

import java.io.EOFException
import scala.concurrent.duration.*

/** The framing switch of [[FrameTransport]] over real sockets, against [[MockServer]] or a raw
  * socket where the exact bytes matter.
  */
class FrameTransportSuite extends CatsEffectSuite:

  override val munitIOTimeout: Duration = 30.seconds

  private val timeout = 5.seconds

  private val query: Request =
    Request.Query("SELECT release_version FROM system.local", QueryParameters(Consistency.One))

  /** A client connection: its transport, and a queue fed by a background reader. */
  private final class Client(
      val transport: FrameTransport[IO],
      inbox: Queue[IO, Either[Throwable, Envelope]]
  ):
    /** The next envelope. The end of the connection is an [[EOFException]]. */
    def next: IO[Envelope] = inbox.take.timeout(timeout).rethrow

    /** The next envelope, decoded as a response. */
    def nextBody: IO[FrameBody[Response]] =
      next.flatMap(envelope => attempt(Messages.decodeResponseEnvelope(envelope)))

  /** Connects to `server`, reading envelopes in the background until the connection ends. */
  private def connect(
      server: MockServer,
      maxBodySize: Int = Envelope.DefaultMaxBodySize
  ): Resource[IO, Client] =
    for
      socket    <- Network[IO].connect(server.address)
      transport <- Resource.eval(FrameTransport(socket, maxBodySize))
      inbox     <- Resource.eval(Queue.unbounded[IO, Either[Throwable, Envelope]])
      _         <- transport.incoming
        .evalMap(envelope => inbox.offer(Right(envelope)))
        .compile
        .drain
        .attempt
        .flatMap {
          case Left(err) => inbox.offer(Left(err))
          case Right(_)  =>
            inbox.offer(Left(new EOFException("the server closed the connection")))
        }
        .background
    yield new Client(transport, inbox)

  private def attempt[A](result: Attempt[A]): IO[A] =
    result.fold(err => IO.raiseError(ProtocolException(err)), IO.pure)

  /** Sends `request` from `client`, in `version`, on `stream`. */
  private def send(
      client: Client,
      request: Request,
      version: ProtocolVersion,
      stream: Short = 1
  ): IO[Unit] =
    attempt(Messages.requestEnvelope(version, stream, request))
      .flatMap(envelope => client.transport.write(Chunk.from(List(envelope))))

  /** OPTIONS in a v4 envelope, then STARTUP in v5 answered by a bare READY. */
  private def handshakeV5(client: Client, peer: MockPeer): IO[Unit] =
    for
      _         <- send(client, Request.Options, V4)
      options   <- peer.nextRequest()
      _         <- IO(assertEquals(options.version, V4))
      _         <- peer.respond(options, Response.Supported(Map("CQL_VERSION" -> List("3.4.7"))))
      supported <- client.nextBody
      _         <- IO(assertEquals(supported.message.opcode, Opcode.Supported))
      _         <- send(client, Request.Startup(Request.DefaultStartupOptions), V5)
      startup   <- peer.nextRequest()
      _         <- IO(assertEquals(startup.version, V5))
      _         <- peer.respond(startup, Response.Ready)
      ready     <- client.nextBody
      _         <- IO(assertEquals(ready.message, Response.Ready))
    yield ()

  /** The server-side address of a raw socket, which must be an IP address. */
  private def boundAddress(address: GenSocketAddress): IO[SocketAddress[Host]] =
    address match
      case sa: SocketAddress[Host @unchecked] => IO.pure(sa)
      case other                              =>
        IO.raiseError(new IllegalStateException(s"the server is not bound to an IP: $other"))

  test("v4: OPTIONS, STARTUP and QUERY/RESULT never switch framing on either side") {
    MockServer.resource.use { server =>
      connect(server).use { client =>
        for
          peer    <- server.nextPeer()
          _       <- send(client, Request.Options, V4)
          options <- peer.nextRequest()
          _       <- IO(assertEquals(options.request, Request.Options))
          supported = Response.Supported(Map("CQL_VERSION" -> List("3.0.0")))
          _            <- peer.respond(options, supported)
          answer       <- client.nextBody
          _            <- IO(assertEquals(answer.message, supported))
          _            <- send(client, Request.Startup(Request.DefaultStartupOptions), V4)
          startup      <- peer.nextRequest()
          _            <- peer.respond(startup, Response.Ready)
          ready        <- client.nextBody
          _            <- IO(assertEquals(ready.message, Response.Ready))
          _            <- send(client, query, V4)
          received     <- peer.nextRequest()
          _            <- IO(assertEquals(received.request, query))
          _            <- peer.respond(received, Response.Result(ResultBody.Void))
          result       <- client.nextBody
          _            <- IO(assertEquals(result.message, Response.Result(ResultBody.Void)))
          clientFramed <- client.transport.isFramed
          peerFramed   <- peer.isFramed
          _            <- IO(assert(!clientFramed && !peerFramed, "v4 must never frame"))
        yield ()
      }
    }
  }

  test("v4 never switches even when a v4 READY is seen, and bare traffic keeps working") {
    MockServer.resource.use { server =>
      connect(server).use { client =>
        for
          peer <- server.nextPeer()
          ready = Messages.responseEnvelope(V4, 0, FrameBody[Response](Response.Ready))
          _            <- attempt(ready).flatMap(e => peer.writeEnvelopes(List(e)))
          seen         <- client.nextBody
          _            <- IO(assertEquals(seen.message, Response.Ready))
          clientFramed <- client.transport.isFramed
          peerFramed   <- peer.isFramed
          _            <- IO(assert(!clientFramed && !peerFramed))
          _            <- send(client, query, V4)
          received     <- peer.nextRequest()
          _            <- IO(assertEquals(received.request, query))
        yield ()
      }
    }
  }

  test("v4: responses arrive whole and in order however the socket cuts them, then garbage fails") {
    MockServer.resource.use { server =>
      connect(server).use { client =>
        val names = List.tabulate(20)(i => s"ks$i")
        for
          peer      <- server.nextPeer()
          envelopes <- names.zipWithIndex.traverse { (name, i) =>
            val body = FrameBody[Response](Response.Result(ResultBody.SetKeyspace(name)))
            attempt(Messages.responseEnvelope(V4, i.toShort, body))
          }
          encoded <- envelopes.traverse(e => attempt(Envelope.codec().encode(e)).map(_.bytes))
          bytes = encoded.reduce(_ ++ _)
          size  = encoded.head.size
          // several whole envelopes and a part of a header; the rest of it and a part of a body
          cuts = List(size * 3 + 4, size * 4 + 12)
          _        <- peer.writeRaw(bytes.take(cuts.head)) *> IO.sleep(50.millis)
          _        <- peer.writeRaw(bytes.slice(cuts.head, cuts.last)) *> IO.sleep(50.millis)
          _        <- peer.writeRaw(bytes.drop(cuts.last) ++ ByteVector.fill(16)(0x7f))
          received <- names.traverse(_ => client.next)
          _        <- IO(assertEquals(received, envelopes))
          failure  <- client.next.attempt
          _ <- IO(assert(failure.left.exists(_.isInstanceOf[ProtocolException]), s"got $failure"))
        yield ()
      }
    }
  }

  test("v5: STARTUP is answered by a bare READY, then QUERY/RESULT travel in segments") {
    MockServer.resource.use { server =>
      connect(server).use { client =>
        for
          peer         <- server.nextPeer()
          _            <- handshakeV5(client, peer)
          clientFramed <- client.transport.isFramed
          peerFramed   <- peer.isFramed
          _            <- IO(assert(clientFramed && peerFramed, "READY must switch both sides"))
          _            <- send(client, query, V5)
          received     <- peer.nextRequest()
          _            <- IO(assertEquals(received.request, query))
          _            <- IO(assertEquals(received.version, V5))
          _            <- peer.respond(received, Response.Result(ResultBody.Void))
          result       <- client.nextBody
          _            <- IO(assertEquals(result.message, Response.Result(ResultBody.Void)))
        yield ()
      }
    }
  }

  test("v5: AUTHENTICATE switches framing, and AUTH_RESPONSE / AUTH_SUCCESS travel in segments") {
    MockServer.resource.use { server =>
      connect(server).use { client =>
        val authenticator = "org.apache.cassandra.auth.PasswordAuthenticator"
        for
          peer         <- server.nextPeer()
          _            <- send(client, Request.Startup(Request.DefaultStartupOptions), V5)
          startup      <- peer.nextRequest()
          _            <- peer.respond(startup, Response.Authenticate(authenticator))
          auth         <- client.nextBody
          _            <- IO(assertEquals(auth.message, Response.Authenticate(authenticator)))
          response     <- attempt[Request](Request.plainAuth("cassandra", "secret"))
          _            <- send(client, response, V5)
          received     <- peer.nextRequest()
          _            <- IO(assertEquals(received.request, response))
          _            <- peer.respond(received, Response.AuthSuccess(None))
          success      <- client.nextBody
          _            <- IO(assertEquals(success.message, Response.AuthSuccess(None)))
          clientFramed <- client.transport.isFramed
          peerFramed   <- peer.isFramed
          _            <- IO(assert(clientFramed && peerFramed))
        yield ()
      }
    }
  }

  test("v5 on the wire: OPTIONS is bare before READY and framed after it, byte for byte") {
    val bareOptions   = ByteVector.fromValidHex("050000010500000000")
    val framedOptions = ByteVector.fromValidHex("090002a4c8c1050000010500000000b5557486")
    val readyBytes    = ByteVector.fromValidHex("850000000200000000")

    Network[IO].bind(SocketAddress(ip"127.0.0.1", Port.Wildcard)).use { serverSocket =>
      val serverSide: IO[(ByteVector, ByteVector)] =
        serverSocket.accept
          .take(1)
          .evalMap { (socket: Socket[IO]) =>
            for
              before <- socket.readN(bareOptions.size.toInt)
              _      <- socket.write(Chunk.byteVector(readyBytes))
              after  <- socket.readN(framedOptions.size.toInt)
            yield (before.toByteVector, after.toByteVector)
          }
          .compile
          .onlyOrError

      val clientSide: IO[Unit] =
        boundAddress(serverSocket.address).flatMap { address =>
          Network[IO].connect(address).use { socket =>
            for
              transport <- FrameTransport(socket)
              options   <- attempt(Messages.requestEnvelope(V5, 1, Request.Options))
              _         <- transport.write(Chunk.from(List(options)))
              ready     <- transport.incoming.take(1).compile.toList
              _         <- IO(assertEquals(ready.map(_.opcode), List(Opcode.Ready)))
              _         <- transport.write(Chunk.from(List(options)))
            yield ()
          }
        }

      (serverSide, clientSide).parTupled.timeout(timeout).map { case ((before, after), _) =>
        assertEquals(before, bareOptions)
        assertEquals(after, framedOptions)
      }
    }
  }

  test("v5: one write of [READY, RESULT] sends READY bare and RESULT in a segment") {
    MockServer.resource.use { server =>
      connect(server).use { client =>
        for
          peer   <- server.nextPeer()
          ready  <- attempt(Messages.responseEnvelope(V5, 0, FrameBody[Response](Response.Ready)))
          result <- attempt(
            Messages.responseEnvelope(
              V5,
              1,
              FrameBody[Response](Response.Result(ResultBody.Void))
            )
          )
          _            <- peer.writeEnvelopes(List(ready, result))
          first        <- client.next
          second       <- client.next
          _            <- IO(assertEquals(first.opcode, Opcode.Ready))
          _            <- IO(assertEquals(second.opcode, Opcode.Result))
          _            <- IO(assertEquals(second.stream, 1.toShort))
          clientFramed <- client.transport.isFramed
          peerFramed   <- peer.isFramed
          _            <- IO(assert(clientFramed && peerFramed))
        yield ()
      }
    }
  }

  test("v5: a response above 128 KiB arrives intact, and so does a request of that size") {
    val payload = ByteVector.view(Array.tabulate[Byte](200 * 1024)(i => (i % 251).toByte))
    MockServer.resource.use { server =>
      connect(server).use { client =>
        val request: Request   = Request.AuthResponse(Some(payload))
        val response: Response = Response.AuthChallenge(Some(payload.reverse))
        for
          peer <- server.nextPeer()
          _    <- handshakeV5(client, peer)
          _    <- IO(
            assert(payload.size > Segment.MaxPayloadSize.toLong, "the payload must need fragments")
          )
          _         <- send(client, request, V5)
          received  <- peer.nextRequest()
          _         <- IO(assertEquals(received.request, request))
          _         <- peer.respond(received, response)
          challenge <- client.nextBody
          _         <- IO(assertEquals(challenge.message, response))
        yield ()
      }
    }
  }

  test("garbage bytes fail incoming with a ProtocolException") {
    MockServer.resource.use { server =>
      Network[IO].connect(server.address).use { socket =>
        for
          transport <- FrameTransport(socket)
          peer      <- server.nextPeer()
          _         <- peer.writeRaw(ByteVector.fill(9)(0xff.toByte))
          result    <- transport.incoming.compile.toList.timeout(timeout).attempt
          _ <- IO(assert(result.left.exists(_.isInstanceOf[ProtocolException]), result.toString))
        yield ()
      }
    }
  }

  test("a peer closing in the middle of a frame fails incoming with a ProtocolException") {
    MockServer.resource.use { server =>
      Network[IO].connect(server.address).use { socket =>
        for
          transport <- FrameTransport(socket)
          peer      <- server.nextPeer()
          // A READY header announcing 10 body bytes, followed by only 4 of them.
          _      <- peer.writeRaw(ByteVector.fromValidHex("84000000020000000a01020304"))
          _      <- peer.close
          result <- transport.incoming.compile.toList.timeout(timeout).attempt
          _ <- IO(assert(result.left.exists(_.isInstanceOf[ProtocolException]), result.toString))
        yield ()
      }
    }
  }

  test("a clean close ends incoming without an error") {
    MockServer.resource.use { server =>
      Network[IO].connect(server.address).use { socket =>
        for
          transport <- FrameTransport(socket)
          peer      <- server.nextPeer()
          _         <- peer.close
          frames    <- transport.incoming.compile.toList.timeout(timeout)
          _         <- IO(assertEquals(frames, Nil))
        yield ()
      }
    }
  }

  test("a body above maxBodySize fails as soon as the header arrives") {
    MockServer.resource.use { server =>
      Network[IO].connect(server.address).use { socket =>
        for
          transport <- FrameTransport(socket, maxBodySize = 64)
          peer      <- server.nextPeer()
          // A v4 READY header announcing 1000 body bytes; the peer sends nothing else and keeps
          // the connection open, so only an early check can fail before the timeout.
          _      <- peer.writeRaw(ByteVector.fromValidHex("8400000002000003e8"))
          result <- transport.incoming.compile.drain.timeout(timeout).attempt
          _ <- IO(assert(result.left.exists(_.isInstanceOf[ProtocolException]), result.toString))
        yield ()
      }
    }
  }
