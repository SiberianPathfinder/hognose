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

package hognose.protocol.it

import cats.effect.{IO, Ref, Resource}
import cats.effect.std.{Mutex, Queue}
import com.comcast.ip4s.{Host, SocketAddress}
import fs2.{Chunk, Pull, Stream}
import fs2.io.net.{Network, Socket}
import scodec.{Attempt, Err}
import scodec.bits.ByteVector
import hognose.protocol.{ProtocolException, ProtocolVersion}
import hognose.protocol.frame.{Envelope, FrameBody, FrameHeader, Opcode, Segment, SegmentStream}
import hognose.protocol.message.{EventBody, Messages, Request, Response}

import scala.concurrent.duration.*

/** A deliberately minimal client for integration tests: one request in flight at a time, no
  * pooling, retries or reconnects. It is not the connection layer, only enough to drive the codecs
  * against a real server and look at what comes back.
  *
  * With protocol v5 the connection switches framing like a real client: envelopes travel bare until
  * the server answers STARTUP with READY or AUTHENTICATE, and inside segments from then on, in both
  * directions.
  *
  * @param version
  *   the protocol version of every envelope this connection sends, unless a request overrides it.
  */
final class RawConnection private (
    val version: ProtocolVersion,
    socket: Socket[IO],
    responses: Queue[IO, Either[Throwable, Envelope]],
    events: Queue[IO, Either[Throwable, Envelope]],
    lock: Mutex[IO],
    nextStream: Ref[IO, Short],
    framed: Ref[IO, Boolean],
    fragments: Ref[IO, Int]
):

  /** Sends `request` and returns the raw response frame together with its decoded body.
    *
    * @param envelopeVersion
    *   the version of this one envelope, e.g. a v4 OPTIONS before a v5 STARTUP.
    */
  def exchange(
      request: Request,
      tracing: Boolean = false,
      customPayload: Map[String, Option[ByteVector]] = Map.empty,
      envelopeVersion: Option[ProtocolVersion] = None
  ): IO[(Envelope, FrameBody[Response])] =
    lock.lock.surround {
      for
        stream   <- nextStream.getAndUpdate(s => ((s + 1) % 32768).toShort)
        envelope <- RawConnection.attempt(
          Messages.requestEnvelope(
            envelopeVersion.getOrElse(version),
            stream,
            request,
            tracing,
            customPayload
          )
        )
        bytes    <- framed.get.flatMap(f => RawConnection.attempt(RawConnection.wire(envelope, f)))
        _        <- socket.write(Chunk.byteVector(bytes))
        response <- responses.take.timeout(30.seconds).rethrow
        _        <- IO.raiseUnless(response.stream == stream)(
          new IllegalStateException(
            s"sent stream $stream, got a response on stream ${response.stream}"
          )
        )
        _    <- IO.whenA(RawConnection.switchesFraming(version, response))(framed.set(true))
        body <- RawConnection.attempt(Messages.decodeResponseEnvelope(response))
      yield (response, body)
    }

  /** Sends `request` and returns the decoded response body. */
  def send(request: Request, tracing: Boolean = false): IO[FrameBody[Response]] =
    exchange(request, tracing).map(_._2)

  /** Sends `request` and returns only the response message. */
  def ask(request: Request): IO[Response] = send(request).map(_.message)

  /** The next EVENT the server pushed on this connection (stream -1). */
  def nextEvent(timeout: FiniteDuration = 30.seconds): IO[(Envelope, EventBody)] =
    events.take.timeout(timeout).rethrow.flatMap { envelope =>
      RawConnection.attempt(Messages.decodeResponseEnvelope(envelope)).flatMap { body =>
        body.message match
          case Response.Event(event) => IO.pure((envelope, event))
          case other => IO.raiseError(new IllegalStateException(s"stream -1 carried $other"))
      }
    }

  /** How many non-self-contained segments (fragments of large envelopes) the server has sent. */
  def fragmentsReceived: IO[Int] = fragments.get

object RawConnection:

  /** Opens a TCP connection without any handshake. */
  def connect(
      address: SocketAddress[Host],
      version: ProtocolVersion
  ): Resource[IO, RawConnection] =
    for
      socket     <- Network[IO].connect(address)
      responses  <- Resource.eval(Queue.unbounded[IO, Either[Throwable, Envelope]])
      events     <- Resource.eval(Queue.unbounded[IO, Either[Throwable, Envelope]])
      lock       <- Resource.eval(Mutex[IO])
      nextStream <- Resource.eval(Ref[IO].of(0.toShort))
      framed     <- Resource.eval(Ref[IO].of(false))
      fragments  <- Resource.eval(Ref[IO].of(0))
      reader = incoming(socket.reads, version, fragments)
        .evalMap { envelope =>
          if envelope.stream == -1 then events.offer(Right(envelope))
          else responses.offer(Right(envelope))
        }
        // A broken stream must fail the waiting request, not leave it to time out.
        .handleErrorWith(e => Stream.eval(responses.offer(Left(e)) *> events.offer(Left(e))))
      _ <- reader.compile.drain.background
    yield new RawConnection(
      version,
      socket,
      responses,
      events,
      lock,
      nextStream,
      framed,
      fragments
    )

  /** Connects and completes STARTUP, expecting READY (the test server runs without auth). */
  def ready(address: SocketAddress[Host], version: ProtocolVersion): Resource[IO, RawConnection] =
    connect(address, version).evalTap { connection =>
      connection.ask(Request.Startup(Request.DefaultStartupOptions)).flatMap {
        case Response.Ready => IO.unit
        case other => IO.raiseError(new IllegalStateException(s"STARTUP answered with $other"))
      }
    }

  def attempt[A](result: Attempt[A]): IO[A] =
    result.fold(err => IO.raiseError(ProtocolException(err)), IO.pure)

  /** In v5, the server's READY or AUTHENTICATE (its answer to STARTUP) is the last bare envelope.
    */
  private def switchesFraming(version: ProtocolVersion, response: Envelope): Boolean =
    version == ProtocolVersion.V5 &&
      (response.opcode == Opcode.Ready || response.opcode == Opcode.Authenticate)

  /** The bytes of one outgoing envelope: bare, or packed into segments once framing is on. */
  private def wire(envelope: Envelope, framed: Boolean): Attempt[ByteVector] =
    if !framed then Envelope.codec().encode(envelope).map(_.bytes)
    else
      SegmentStream.pack(List(envelope)).flatMap { segments =>
        segments.foldLeft(Attempt.successful(ByteVector.empty)) { (acc, segment) =>
          acc.flatMap(bytes => Segment.codec().encode(segment).map(bytes ++ _.bytes))
        }
      }

  /** Incoming envelopes: bare envelopes until the one that switches framing, then segments for the
    * rest of the bytes, including any already buffered behind that envelope.
    */
  private def incoming(
      in: Stream[IO, Byte],
      version: ProtocolVersion,
      fragments: Ref[IO, Int]
  ): Stream[IO, Envelope] =
    def segmented(rest: ByteVector, tail: Stream[IO, Byte]): Pull[IO, Envelope, Unit] =
      (Stream.chunk(Chunk.byteVector(rest)) ++ tail)
        .through(SegmentStream.decoder[IO]())
        .evalTap(segment => IO.whenA(!segment.selfContained)(fragments.update(_ + 1)))
        .through(SegmentStream.envelopes[IO]())
        .pull
        .echo

    def bare(tail: Stream[IO, Byte], buffer: ByteVector): Pull[IO, Envelope, Unit] =
      nextBare(buffer) match
        case Left(err)                     => Pull.raiseError[IO](ProtocolException(err))
        case Right(Some((envelope, rest))) =>
          Pull.output1(envelope) >>
            (if switchesFraming(version, envelope) then segmented(rest, tail)
             else bare(tail, rest))
        case Right(None) =>
          tail.pull.uncons.flatMap {
            case Some((chunk, next))    => bare(next, buffer ++ chunk.toByteVector)
            case None if buffer.isEmpty => Pull.done
            case None                   =>
              Pull.raiseError[IO](
                ProtocolException(Err(s"stream ended inside a frame, ${buffer.size} bytes left"))
              )
          }

    bare(in, ByteVector.empty).stream

  /** The first complete bare envelope in `buffer` and the bytes after it, or None if incomplete. */
  private def nextBare(buffer: ByteVector): Either[Err, Option[(Envelope, ByteVector)]] =
    if buffer.size < FrameHeader.Size then Right(None)
    else
      FrameHeader.codec.decode(buffer.take(FrameHeader.Size.toLong).bits).toEither.flatMap {
        result =>
          val total = FrameHeader.Size.toLong + result.value.length
          if buffer.size < total then Right(None)
          else
            Envelope.codec().decode(buffer.take(total).bits).toEither.map { decoded =>
              Some((decoded.value, buffer.drop(total)))
            }
      }
