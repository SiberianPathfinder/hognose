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

import cats.effect.{Concurrent, Ref}
import cats.syntax.all.*
import fs2.{Chunk, Pull, Stream}
import fs2.io.net.Socket
import scodec.{Attempt, Err}
import scodec.bits.ByteVector
import hognose.core.Compression
import hognose.protocol.{ProtocolException, ProtocolVersion}
import hognose.protocol.frame.{Envelope, Flags, Frame, FrameHeader, Opcode, SegmentStream}

import scala.annotation.tailrec

/** Moves envelopes over a socket and handles the framing switch of protocol v5.
  *
  * Envelopes travel bare until a v5 READY or AUTHENTICATE passes through this transport — read by a
  * client, written by a server. From then on both directions use v5 segments: that is the end of
  * the handshake in native_protocol_v5.spec §2.3. A v4 connection never switches.
  *
  * The rule depends only on what crosses the wire, so the same class serves the client and the mock
  * server used in tests. It relies on the handshake being sequential: nothing else is sent between
  * STARTUP and its answer.
  *
  * Compression, once [[enableCompression]] turns it on, also lives here, below the message layer:
  * v4 envelope bodies are compressed and decompressed one by one (the Compression flag is cleared
  * on the way in), and v5 segments are compressed whole once framing is on.
  */
private[hognose] final class FrameTransport[F[_]: Concurrent] private (
    socket: Socket[F],
    framed: Ref[F, Boolean],
    compression: Ref[F, Option[Compression]],
    private[net] val maxBodySize: Int
):

  /** The envelopes read from the socket, in order. Malformed input fails the stream with a
    * [[ProtocolException]]; the stream ends when the peer closes the connection. It must be
    * consumed at most once.
    */
  def incoming: Stream[F, Envelope] =
    def segmented(rest: ByteVector, tail: Stream[F, Byte]): Pull[F, Envelope, Unit] =
      // Compression is on before STARTUP, so it is known by the time framing switches.
      Pull.eval(compression.get).flatMap { current =>
        (Stream.chunk(Chunk.byteVector(rest)) ++ tail)
          .through(SegmentStream.decoder[F](current.map(_.segment)))
          .through(SegmentStream.envelopes[F](maxBodySize))
          .pull
          .echo
      }

    def bare(tail: Stream[F, Byte], buffer: ByteVector): Pull[F, Envelope, Unit] =
      // A server switches after writing READY, so the flag is checked before each v5 envelope.
      Pull.eval((framed.get, compression.get).tupled).flatMap { (isFramed, current) =>
        if isFramed then segmented(buffer, tail)
        else
          FrameTransport.nextBare(buffer, maxBodySize, current) match
            case Left(err)                     => Pull.raiseError[F](ProtocolException(err))
            case Right(Some((envelope, rest))) =>
              if FrameTransport.switchesFraming(envelope) then
                Pull.eval(framed.set(true)) >> Pull.output1(envelope) >> segmented(rest, tail)
              else if envelope.version == ProtocolVersion.V4 then
                val (more, left) = FrameTransport.allV4(rest, maxBodySize, current)
                Pull.output(Chunk.from(envelope :: more)) >> bare(tail, left)
              else Pull.output1(envelope) >> bare(tail, rest)
            case Right(None) =>
              tail.pull.uncons.flatMap {
                case Some((chunk, next))    => bare(next, buffer ++ chunk.toByteVector)
                case None if buffer.isEmpty => Pull.done
                case None                   =>
                  Pull.raiseError[F](
                    ProtocolException(
                      Err(s"connection closed inside a frame, ${buffer.size} bytes left over")
                    )
                  )
              }
      }

    bare(socket.reads, ByteVector.empty).stream

  /** Writes `envelopes` in one socket write: bare, or packed into segments once framing is on. A v5
    * READY or AUTHENTICATE among them turns framing on for every envelope after it. Concurrent
    * calls must be serialised by the caller.
    */
  def write(envelopes: Chunk[Envelope]): F[Unit] =
    (framed.get, compression.get).tupled
      .flatMap { (isFramed, current) =>
        FrameTransport.encode(envelopes.toList, isFramed, current, maxBodySize) match
          case Attempt.Successful((bytes, nowFramed)) =>
            // The flag goes up before the bytes leave: once a server's READY is on the wire the
            // client may answer at once, and the reader must already expect segments. Nothing
            // arrives earlier, since the client waits for READY.
            framed.set(true).whenA(nowFramed && !isFramed) >> socket.write(Chunk.byteVector(bytes))
          case Attempt.Failure(err) => Concurrent[F].raiseError[Unit](ProtocolException(err))
      }

  /** Whether the v5 framing switch has happened. */
  def isFramed: F[Boolean] = framed.get

  /** Compresses with `algorithm` from now on: every later v4 envelope except STARTUP and OPTIONS,
    * and every v5 segment once framing is on. Compressed v4 envelopes are accepted from now on.
    * Turn it on before writing STARTUP (a client) or READY (a server); the handshake is sequential,
    * so nothing is in flight then.
    */
  def enableCompression(algorithm: Compression): F[Unit] = compression.set(Some(algorithm))

private[hognose] object FrameTransport:

  /** A transport over `socket`, starting with bare envelopes. */
  def apply[F[_]: Concurrent](
      socket: Socket[F],
      maxBodySize: Int = Envelope.DefaultMaxBodySize
  ): F[FrameTransport[F]] =
    (Ref.of[F, Boolean](false), Ref.of[F, Option[Compression]](None)).mapN {
      (framed, compression) =>
        new FrameTransport(socket, framed, compression, maxBodySize)
    }

  /** The v4 envelopes that `buffer` starts with, and what is left: nothing, a part of an envelope,
    * or something for [[nextBare]] to report.
    */
  private def allV4(
      buffer: ByteVector,
      maxBodySize: Int,
      compression: Option[Compression]
  ): (List[Envelope], ByteVector) =
    @tailrec
    def go(buffer: ByteVector, before: List[Envelope]): (List[Envelope], ByteVector) =
      nextBare(buffer, maxBodySize, compression) match
        case Right(Some((envelope, rest))) if envelope.version == ProtocolVersion.V4 =>
          go(rest, envelope :: before)
        case _ => (before.reverse, buffer)
    go(buffer, Nil)

  /** A v5 READY or AUTHENTICATE: the last bare envelope of a v5 connection. */
  private[net] def switchesFraming(envelope: Envelope): Boolean =
    envelope.version == ProtocolVersion.V5 &&
      (envelope.opcode == Opcode.Ready || envelope.opcode == Opcode.Authenticate)

  /** The bytes of `envelopes` in order, and whether framing is on after them. Bare envelopes up to
    * and including a switching one are written bare, the rest as segments.
    */
  private def encode(
      envelopes: List[Envelope],
      framed: Boolean,
      compression: Option[Compression],
      maxBodySize: Int
  ): Attempt[(ByteVector, Boolean)] =
    def segments(envelopes: List[Envelope]): Attempt[ByteVector] =
      SegmentStream.encode(envelopes, compression.map(_.segment), maxBodySize)
    if framed then segments(envelopes).map((_, true))
    else
      val (before, after) = envelopes.span(e => !switchesFraming(e))
      after match
        case Nil               => bareBytes(before, compression, maxBodySize).map((_, false))
        case switching :: rest =>
          for
            head <- bareBytes(before :+ switching, compression, maxBodySize)
            tail <- segments(rest)
          yield (head ++ tail, true)

  /** Bare envelopes, v4 bodies compressed when compression is on, unless that takes them over
    * `maxBodySize`: what does not compress grows a little.
    */
  private def bareBytes(
      envelopes: List[Envelope],
      compression: Option[Compression],
      maxBodySize: Int
  ): Attempt[ByteVector] =
    val codec = Envelope.codec(maxBodySize)
    envelopes.foldLeft(Attempt.successful(ByteVector.empty)) { (acc, envelope) =>
      for
        bytes      <- acc
        compressed <- compression.fold(Attempt.successful(envelope)) { c =>
          Frame
            .compressEnvelope(envelope, c.envelope)
            .map(smaller => if smaller.body.size > maxBodySize then envelope else smaller)
        }
        encoded <- codec.encode(compressed)
      yield bytes ++ encoded.bytes
    }

  /** The first complete bare envelope in `buffer` and the bytes after it, or None if incomplete. A
    * body above `maxBodySize` fails as soon as the header is read, and so does a v4 body that
    * decompresses to more than that. A compressed v4 envelope is decompressed with `compression`,
    * and fails without it.
    */
  private def nextBare(
      buffer: ByteVector,
      maxBodySize: Int,
      compression: Option[Compression]
  ): Either[Err, Option[(Envelope, ByteVector)]] =
    if buffer.size < FrameHeader.Size then Right(None)
    else
      FrameHeader.codec.decode(buffer.take(FrameHeader.Size.toLong).bits).toEither.flatMap {
        result =>
          val length = result.value.length
          val total  = FrameHeader.Size.toLong + length
          if length > maxBodySize then Left(Envelope.tooLarge(length.toLong, maxBodySize))
          else if buffer.size < total then Right(None)
          else
            for
              decoded <- Envelope.codec(maxBodySize).decode(buffer.take(total).bits).toEither
              plain   <- decompressed(decoded.value, compression, maxBodySize)
            yield Some((plain, buffer.drop(total)))
      }

  /** `envelope` with its v4 body decompressed when it is flagged as compressed. */
  private def decompressed(
      envelope: Envelope,
      compression: Option[Compression],
      maxBodySize: Int
  ): Either[Err, Envelope] =
    if envelope.version != ProtocolVersion.V4 || !envelope.flags.has(Flags.Compression) then
      Right(envelope)
    else
      compression match
        case None    => Left(Err("the frame is compressed, but no compression was negotiated"))
        case Some(c) => Frame.decompressEnvelope(envelope, c.envelope, maxBodySize).toEither
