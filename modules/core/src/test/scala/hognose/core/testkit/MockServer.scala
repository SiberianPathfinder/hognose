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

import cats.effect.std.{Mutex, Queue, Supervisor}
import cats.effect.{IO, Resource}
import com.comcast.ip4s.*
import fs2.{Chunk, Stream}
import fs2.io.net.{Network, Socket}
import fs2.io.net.tls.TLSContext
import scodec.Attempt
import scodec.bits.ByteVector
import hognose.core.Compression
import hognose.core.net.FrameTransport
import hognose.protocol.{ProtocolException, ProtocolVersion}
import hognose.protocol.frame.{Envelope, FrameBody}
import hognose.protocol.message.{ErrorBody, ErrorKind, EventBody, Messages, Request, Response}

import scala.concurrent.duration.*

/** A scripted native-protocol server on localhost for tests without Docker.
  *
  * Every accepted TCP connection becomes a [[MockPeer]] that the test drives step by step: read the
  * next request, answer it (or not, or late, or out of order), push events, write garbage, close.
  * Peers use [[FrameTransport]], so the v5 framing switch happens exactly as on a real server.
  */
final class MockServer private (
    val address: SocketAddress[Host],
    peers: Queue[IO, MockPeer]
):

  /** The next accepted connection, in accept order. Fails after `timeout`. */
  def nextPeer(timeout: FiniteDuration = 5.seconds): IO[MockPeer] =
    peers.take.timeout(timeout)

object MockServer:
  /** Binds an ephemeral port on 127.0.0.1 and accepts connections in the background until released.
    * Releasing closes every peer.
    */
  def resource: Resource[IO, MockServer] = serving(Resource.pure)

  /** Like [[resource]], but every connection is TLS with `context` (which holds the server key).
    * The TLS handshake runs when the peer first reads, so a client whose handshake fails is still a
    * peer, one whose first [[MockPeer.nextRequest]] fails.
    */
  def tls(context: TLSContext[IO]): Resource[IO, MockServer] =
    serving(socket => context.serverBuilder(socket).build)

  private def serving(wrap: Socket[IO] => Resource[IO, Socket[IO]]): Resource[IO, MockServer] =
    for
      serverSocket <- Network[IO].bind(SocketAddress(ip"127.0.0.1", Port.Wildcard))
      address      <- Resource.eval(boundAddress(serverSocket.address))
      peers        <- Resource.eval(Queue.unbounded[IO, MockPeer])
      supervisor   <- Supervisor[IO]
      // fs2 closes an accepted socket when the scope of its element ends, so each socket is kept
      // in a stream that never ends: the socket lives until the server is released.
      _ <- serverSocket.accept
        .map { accepted =>
          Stream.resource(wrap(accepted)).flatMap { socket =>
            Stream.eval(MockPeer.open(socket, supervisor).flatMap(peers.offer)) ++ Stream.never[IO]
          }
        }
        .parJoinUnbounded
        .compile
        .drain
        .background
    yield new MockServer(address, peers)

  /** The bound address as an IP socket address, which the client side needs to connect. */
  private def boundAddress(address: GenSocketAddress): IO[SocketAddress[Host]] =
    address match
      case sa: SocketAddress[Host @unchecked] => IO.pure(sa)
      case other                              =>
        IO.raiseError(new IllegalStateException(s"the server is not bound to an IP: $other"))

/** A request as the server received it. */
final case class Received(envelope: Envelope, body: FrameBody[Request]):
  def stream: Short            = envelope.stream
  def version: ProtocolVersion = envelope.version
  def request: Request         = body.message

/** One client connection, seen from the server side. All methods are safe to call from several
  * fibers; writes are serialised.
  */
final class MockPeer private[testkit] (
    socket: Socket[IO],
    transport: FrameTransport[IO],
    requests: Queue[IO, Either[Throwable, Received]],
    writes: Mutex[IO]
):

  /** The next request, decoded with the version of its own envelope. A frame that does not decode
    * fails this call with the decoding error. Fails after `timeout`, or when the client closed the
    * connection.
    */
  def nextRequest(timeout: FiniteDuration = 5.seconds): IO[Received] =
    requests.take.timeout(timeout).rethrow

  /** Answers `to` on its stream, in its version, with `response` and optional frame extras. */
  def respond(
      to: Received,
      response: Response,
      warnings: List[String] = Nil,
      tracingId: Option[java.util.UUID] = None
  ): IO[Unit] =
    MockPeer
      .attempt(
        Messages.responseEnvelope(
          to.version,
          to.stream,
          FrameBody(tracingId, warnings, Map.empty, response)
        )
      )
      .flatMap(envelope => writeEnvelopes(List(envelope)))

  /** Pushes an EVENT on stream -1 in `version`. */
  def sendEvent(event: EventBody, version: ProtocolVersion): IO[Unit] =
    MockPeer
      .attempt(
        Messages.responseEnvelope(version, -1, FrameBody[Response](Response.Event(event)))
      )
      .flatMap(envelope => writeEnvelopes(List(envelope)))

  /** Writes whole envelopes as they are (through the transport, so framing still applies). */
  def writeEnvelopes(envelopes: List[Envelope]): IO[Unit] =
    writes.lock.surround(transport.write(Chunk.from(envelopes)))

  /** Writes raw bytes straight to the socket, bypassing framing: for malformed-input tests. */
  def writeRaw(bytes: ByteVector): IO[Unit] =
    writes.lock.surround(socket.write(Chunk.byteVector(bytes)))

  /** Answers a standard handshake and returns the version the client chose:
    *   - an optional OPTIONS → SUPPORTED with `PROTOCOL_VERSIONS` listing `supported` the way
    *     Cassandra does (`"4/v4"`, `"5/v5"`), plus `CQL_VERSION` `["3.4.7"]` and `COMPRESSION` with
    *     the names of `compression`; with `advertiseVersions = false`, `PROTOCOL_VERSIONS` is left
    *     out, as Cassandra 3.x and ScyllaDB do;
    *   - STARTUP → READY in the STARTUP's version when that version is in `supported`. Otherwise
    *     ERROR ProtocolError (0x000a) "Invalid or unsupported protocol version (<n>)" as a v4
    *     envelope on the STARTUP's stream, then the connection is closed and this call fails. A
    *     STARTUP `COMPRESSION` of one of `compression` turns it on before READY is written, as
    *     Cassandra does; any other name is answered with ERROR ProtocolError and this call fails.
    */
  def handshake(
      supported: List[ProtocolVersion] = ProtocolVersion.values.toList,
      advertiseVersions: Boolean = true,
      compression: List[Compression] = Nil
  ): IO[ProtocolVersion] =
    handshakeWith(supported, supported, advertiseVersions, compression)

  /** Like [[handshake]], but lists `advertised` in PROTOCOL_VERSIONS and accepts only `accepted` at
    * STARTUP: a server that advertises a version and then refuses it, as some servers do for v5.
    */
  def handshakeAdvertising(
      advertised: List[ProtocolVersion],
      accepted: List[ProtocolVersion]
  ): IO[ProtocolVersion] =
    handshakeWith(advertised, accepted, advertiseVersions = true, compression = Nil)

  private def handshakeWith(
      advertised: List[ProtocolVersion],
      accepted: List[ProtocolVersion],
      advertiseVersions: Boolean,
      compression: List[Compression]
  ): IO[ProtocolVersion] =
    nextRequest().flatMap { received =>
      received.request match
        case Request.Options =>
          val options = supportedOptions(advertised, advertiseVersions, compression)
          respond(received, Response.Supported(options)) *>
            handshakeWith(advertised, accepted, advertiseVersions, compression)
        case Request.Startup(options) if accepted.contains(received.version) =>
          options.get("COMPRESSION") match
            case None       => respond(received, Response.Ready).as(received.version)
            case Some(name) =>
              compression.find(_.name == name) match
                case Some(algorithm) =>
                  transport.enableCompression(algorithm) *>
                    respond(received, Response.Ready).as(received.version)
                case None =>
                  val message = s"Unknown compression algorithm: $name"
                  val error   = Response.Error(ErrorBody(ErrorKind.ProtocolError, message))
                  respond(received, error) *> IO.raiseError(new IllegalStateException(message))
        case Request.Startup(_) =>
          val message = s"Invalid or unsupported protocol version (${received.version.number})"
          val error   = Response.Error(ErrorBody(ErrorKind.ProtocolError, message))
          MockPeer
            .attempt(
              Messages.responseEnvelope(
                ProtocolVersion.V4,
                received.stream,
                FrameBody[Response](error)
              )
            )
            .flatMap(envelope => writeEnvelopes(List(envelope)))
            .flatMap(_ => close)
            .flatMap(_ => IO.raiseError(new IllegalStateException(message)))
        case other =>
          IO.raiseError(
            new IllegalStateException(s"expected OPTIONS or STARTUP, got ${other.opcode}")
          )
    }

  /** Whether the v5 framing switch has happened on this connection. */
  def isFramed: IO[Boolean] = transport.isFramed

  /** Closes the TCP connection. */
  def close: IO[Unit] = socket.endOfOutput

  /** The SUPPORTED options for `supported`, with or without the protocol versions. */
  private def supportedOptions(
      supported: List[ProtocolVersion],
      advertiseVersions: Boolean,
      compression: List[Compression]
  ): Map[String, List[String]] =
    val base: Map[String, List[String]] =
      Map("CQL_VERSION" -> List("3.4.7"), "COMPRESSION" -> compression.map(_.name))
    if advertiseVersions then
      base + ("PROTOCOL_VERSIONS" -> supported
        .sortBy(_.number)
        .map(v => s"${v.number}/v${v.number}"))
    else base

object MockPeer:

  /** Wraps an accepted socket in a transport and starts reading its requests in the background,
    * under `supervisor`, so that releasing the server cancels the reader.
    */
  private[testkit] def open(socket: Socket[IO], supervisor: Supervisor[IO]): IO[MockPeer] =
    for
      transport <- FrameTransport(socket)
      requests  <- Queue.unbounded[IO, Either[Throwable, Received]]
      writes    <- Mutex[IO]
      peer = new MockPeer(socket, transport, requests, writes)
      _ <- supervisor.supervise(read(transport, requests)).void
    yield peer

  /** Queues every request. A request that does not decode is queued as a failure and reading goes
    * on; a framing error or the client closing the connection is queued last.
    */
  private def read(
      transport: FrameTransport[IO],
      requests: Queue[IO, Either[Throwable, Received]]
  ): IO[Unit] =
    transport.incoming
      .map(decodeRequest)
      .evalMap(requests.offer)
      .compile
      .drain
      .attempt
      .flatMap {
        case Left(err) => requests.offer(Left(err))
        case Right(_)  =>
          requests.offer(Left(new IllegalStateException("the client closed the connection")))
      }

  private def decodeRequest(envelope: Envelope): Either[Throwable, Received] =
    Messages.decodeRequestEnvelope(envelope).toEither match
      case Left(err)   => Left(ProtocolException(err))
      case Right(body) => Right(Received(envelope, body))

  /** Turns a failed encoding into an IO error, naming what was malformed. */
  private[testkit] def attempt[A](result: Attempt[A]): IO[A] =
    result.fold(err => IO.raiseError(ProtocolException(err)), IO.pure)
