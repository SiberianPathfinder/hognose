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

package hognose.core.testkit

import cats.effect.std.Queue
import cats.effect.{IO, Resource}
import com.comcast.ip4s.*
import fs2.Chunk
import fs2.io.net.Network
import munit.CatsEffectSuite
import scodec.Attempt
import scodec.bits.ByteVector
import hognose.core.net.FrameTransport
import hognose.protocol.{ProtocolException, ProtocolVersion}
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.frame.{Direction, Envelope, Flags, FrameBody, Opcode}
import hognose.protocol.message.{
  ErrorBody,
  ErrorKind,
  EventBody,
  Messages,
  Request,
  Response,
  StatusChangeType
}

import java.io.EOFException
import scala.concurrent.duration.*

/** Sanity checks of [[MockServer]] and [[MockPeer]] themselves, against a plain client. */
class MockServerSuite extends CatsEffectSuite:

  override val munitIOTimeout: Duration = 30.seconds

  private val timeout = 5.seconds

  private val startup: Request = Request.Startup(Request.DefaultStartupOptions)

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

  private def connect(server: MockServer): Resource[IO, Client] =
    for
      socket    <- Network[IO].connect(server.address)
      transport <- Resource.eval(FrameTransport(socket))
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

  /** Sends `request` from `client`, in `version`, on stream 1. */
  private def send(client: Client, request: Request, version: ProtocolVersion): IO[Unit] =
    attempt(Messages.requestEnvelope(version, 1, request))
      .flatMap(envelope => client.transport.write(Chunk.from(List(envelope))))

  test("v4 handshake: OPTIONS lists the versions, STARTUP is answered with READY") {
    MockServer.resource.use { server =>
      connect(server).use { client =>
        val clientSide: IO[Unit] =
          for
            _         <- send(client, Request.Options, V4)
            supported <- client.nextBody
            _         <- IO(
              assertEquals(
                supported.message,
                Response.Supported(
                  Map(
                    "CQL_VERSION"       -> List("3.4.7"),
                    "COMPRESSION"       -> Nil,
                    "PROTOCOL_VERSIONS" -> List("4/v4", "5/v5")
                  )
                )
              )
            )
            _     <- send(client, startup, V4)
            ready <- client.nextBody
            _     <- IO(assertEquals(ready.message, Response.Ready))
          yield ()
        (server.nextPeer().flatMap(_.handshake()), clientSide).parTupled.flatMap {
          case (version, _) => IO(assertEquals(version, V4))
        }
      }
    }
  }

  test("v5 handshake: READY is bare, and both sides report the switch") {
    MockServer.resource.use { server =>
      connect(server).use { client =>
        val clientSide: IO[Unit] =
          for
            _     <- send(client, startup, V5)
            ready <- client.nextBody
            _     <- IO(assertEquals(ready.message, Response.Ready))
            _     <- client.transport.isFramed.flatMap(framed => IO(assert(framed)))
          yield ()
        server.nextPeer().flatMap { peer =>
          (peer.handshake(), clientSide).parTupled.flatMap { case (version, _) =>
            for
              _      <- IO(assertEquals(version, V5))
              framed <- peer.isFramed
              _      <- IO(assert(framed))
            yield ()
          }
        }
      }
    }
  }

  test("advertiseVersions = false leaves PROTOCOL_VERSIONS out of SUPPORTED") {
    MockServer.resource.use { server =>
      connect(server).use { client =>
        val clientSide: IO[Unit] =
          for
            _         <- send(client, Request.Options, V4)
            supported <- client.nextBody
            _         <- IO(
              assertEquals(
                supported.message,
                Response.Supported(
                  Map("CQL_VERSION" -> List("3.4.7"), "COMPRESSION" -> Nil)
                )
              )
            )
            _     <- send(client, startup, V4)
            ready <- client.nextBody
            _     <- IO(assertEquals(ready.message, Response.Ready))
          yield ()
        (server.nextPeer().flatMap(_.handshake(advertiseVersions = false)), clientSide).parTupled
          .map { case (version, _) => assertEquals(version, V4) }
      }
    }
  }

  test("a STARTUP for an unsupported version gets an ERROR, then the connection closes") {
    MockServer.resource.use { server =>
      connect(server).use { client =>
        val peerSide             = server.nextPeer().flatMap(_.handshake(List(V4))).attempt
        val clientSide: IO[Unit] =
          for
            _     <- send(client, startup, V5)
            reply <- client.nextBody
            _     <- IO(
              assertEquals(
                reply.message,
                Response.Error(
                  ErrorBody(ErrorKind.ProtocolError, "Invalid or unsupported protocol version (5)")
                )
              )
            )
            ended <- client.next.attempt
            _     <- IO(assert(ended.left.exists(_.isInstanceOf[EOFException]), ended.toString))
          yield ()
        (peerSide, clientSide).parTupled.map { case (handshake, _) =>
          assert(handshake.isLeft, s"the handshake should fail, got $handshake")
        }
      }
    }
  }

  test("events are pushed on stream -1") {
    MockServer.resource.use { server =>
      connect(server).use { client =>
        val event = EventBody.StatusChange(
          StatusChangeType.Up,
          SocketAddress(ip"127.0.0.1", port"9042")
        )
        for
          peer     <- server.nextPeer()
          _        <- peer.sendEvent(event, V4)
          envelope <- client.next
          _        <- IO(assertEquals(envelope.stream, (-1).toShort))
          body     <- attempt(Messages.decodeResponseEnvelope(envelope))
          _        <- IO(assertEquals(body.message, Response.Event(event)))
        yield ()
      }
    }
  }

  test("a request that does not decode fails nextRequest, and the connection goes on") {
    MockServer.resource.use { server =>
      connect(server).use { client =>
        // A QUERY whose body is one byte: the long string it starts with is missing.
        val broken =
          Envelope(V4, Direction.Request, Flags.empty, 7, Opcode.Query, ByteVector(0xff.toByte))
        for
          peer    <- server.nextPeer()
          _       <- client.transport.write(Chunk.from(List(broken)))
          failure <- peer.nextRequest().attempt
          _ <- IO(assert(failure.left.exists(_.isInstanceOf[ProtocolException]), failure.toString))
          _ <- send(client, Request.Options, V4)
          options <- peer.nextRequest()
          _       <- IO(assertEquals(options.request, Request.Options))
        yield ()
      }
    }
  }
