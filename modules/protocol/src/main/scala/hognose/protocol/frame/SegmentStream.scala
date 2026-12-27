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

package hognose.protocol.frame

import fs2.{Chunk, Pipe, Pull, RaiseThrowable, Stream}
import scodec.{Attempt, Codec, Err}
import scodec.bits.ByteVector
import hognose.protocol.{ProtocolException, ProtocolVersion}

import scala.annotation.tailrec

/** Byte streams of v5 segments, and envelopes carried in segments. Malformed input fails the stream
  * with a [[hognose.protocol.ProtocolException]].
  *
  * Only v5 envelopes may travel in segments: a v4 envelope fails [[pack]] and [[envelopes]].
  */
object SegmentStream:

  /** Cuts the incoming bytes into segments however they are chunked, checking both CRCs. A stream
    * that ends inside a segment fails.
    */
  def decoder[F[_]: RaiseThrowable](
      compressor: Option[SegmentCompressor] = None
  ): Pipe[F, Byte, Segment] =
    val codec      = Segment.codec(compressor)
    val compressed = compressor.isDefined
    def go(in: Stream[F, Byte], buffer: ByteVector): Pull[F, Segment, Unit] =
      split(buffer, codec, compressed) match
        case Left(err)               => Pull.raiseError[F](ProtocolException(err))
        case Right((segments, rest)) =>
          Pull.output(Chunk.from(segments)) >> in.pull.uncons.flatMap {
            case Some((chunk, tail))  => go(tail, rest ++ chunk.toByteVector)
            case None if rest.isEmpty => Pull.done
            case None                 =>
              Pull.raiseError[F](
                ProtocolException(
                  Err(s"stream ended inside a segment, ${rest.size} bytes left over")
                )
              )
          }

    in => go(in, ByteVector.empty).stream

  /** Reassembles envelopes from segments.
    *   - A self-contained segment must hold one or more whole envelopes and nothing else.
    *   - Consecutive non-self-contained segments are fragments of exactly one envelope: they are
    *     concatenated until the envelope header's length is reached, which must happen exactly at
    *     the end of a fragment.
    *   - An empty segment of either kind, a self-contained segment while fragments are pending, a
    *     stream ending with fragments pending, an envelope body above `maxBodySize`, or an envelope
    *     that is not v5 fails the stream.
    */
  def envelopes[F[_]: RaiseThrowable](
      maxBodySize: Int = Envelope.DefaultMaxBodySize
  ): Pipe[F, Segment, Envelope] =
    def go(in: Stream[F, Segment], pending: ByteVector): Pull[F, Envelope, Unit] =
      in.pull.uncons.flatMap {
        case None if pending.isEmpty => Pull.done
        case None                    =>
          Pull.raiseError[F](
            ProtocolException(
              Err(s"stream ended with a fragmented envelope pending, ${pending.size} bytes so far")
            )
          )
        case Some((chunk, tail)) =>
          reassemble(chunk.toList, pending, maxBodySize) match
            case Left(err)                    => Pull.raiseError[F](ProtocolException(err))
            case Right((envelopes, leftover)) =>
              Pull.output(Chunk.from(envelopes)) >> go(tail, leftover)
      }

    in => go(in, ByteVector.empty).stream

  /** Packs the envelopes with [[pack]] and serialises the segments with [[Segment.codec]], back to
    * back.
    */
  def encode(
      envelopes: List[Envelope],
      compressor: Option[SegmentCompressor] = None,
      maxBodySize: Int = Envelope.DefaultMaxBodySize
  ): Attempt[ByteVector] =
    val codec = Segment.codec(compressor)
    pack(envelopes, maxBodySize).flatMap {
      _.foldLeft(Attempt.successful(ByteVector.empty)) { (acc, segment) =>
        acc.flatMap(bytes => codec.encode(segment).map(bytes ++ _.bytes))
      }
    }

  /** Packs envelopes into segments, in order:
    *   - consecutive envelopes whose encoded sizes together fit in [[Segment.MaxPayloadSize]] share
    *     one self-contained segment (greedy: a segment is closed when the next envelope does not
    *     fit);
    *   - an envelope larger than [[Segment.MaxPayloadSize]] gets segments of its own: its encoding
    *     is cut into non-self-contained fragments of [[Segment.MaxPayloadSize]] bytes, the last one
    *     shorter.
    *
    * Fails for an envelope that is not v5 or whose body exceeds `maxBodySize`.
    */
  def pack(
      envelopes: List[Envelope],
      maxBodySize: Int = Envelope.DefaultMaxBodySize
  ): Attempt[List[Segment]] =
    envelopes
      .foldLeft(Attempt.successful(Vector.empty[ByteVector])) { (acc, envelope) =>
        acc.flatMap(encoded => encodeEnvelope(envelope, maxBodySize).map(encoded :+ _))
      }
      .map(encoded => group(encoded.toList).toList)

  /** Encodes one v5 envelope to its wire bytes. */
  private def encodeEnvelope(envelope: Envelope, maxBodySize: Int): Attempt[ByteVector] =
    if envelope.version != ProtocolVersion.V5 then
      Attempt.failure(
        Err(
          s"segments carry protocol v5 envelopes only, got a v${envelope.version.number} envelope"
        )
      )
    else Envelope.codec(maxBodySize).encode(envelope).map(bits => bits.bytes)

  /** Greedy grouping of encoded envelopes into segments, see [[pack]]. */
  private def group(encoded: List[ByteVector]): Vector[Segment] =
    val max = Segment.MaxPayloadSize.toLong

    /** `acc` plus the segment being built, if it is not empty. */
    def closed(current: ByteVector, acc: Vector[Segment]): Vector[Segment] =
      if current.isEmpty then acc else acc :+ Segment(current, true)

    @tailrec
    def loop(rest: List[ByteVector], current: ByteVector, acc: Vector[Segment]): Vector[Segment] =
      rest match
        case Nil                                     => closed(current, acc)
        case envelope :: tail if envelope.size > max =>
          val fragments = (0L until envelope.size by max).map { start =>
            Segment(envelope.drop(start).take(max), false)
          }
          loop(tail, ByteVector.empty, closed(current, acc) ++ fragments)
        case envelope :: tail if current.size + envelope.size <= max =>
          loop(tail, current ++ envelope, acc)
        case _ =>
          loop(rest, ByteVector.empty, closed(current, acc))

    loop(encoded, ByteVector.empty, Vector.empty)

  /** Takes every complete segment off the front of `buffer`, returning them with the leftover. */
  private def split(
      buffer: ByteVector,
      codec: Codec[Segment],
      compressed: Boolean
  ): Either[Err, (Vector[Segment], ByteVector)] =
    @tailrec
    def loop(acc: Vector[Segment], rest: ByteVector): Either[Err, (Vector[Segment], ByteVector)] =
      if rest.size < Segment.headerSize(compressed).toLong then Right((acc, rest))
      else
        Segment
          .totalLength(rest, compressed)
          .toEither
          .left
          .map(_.pushContext("segment header")) match
          case Left(err)    => Left(err)
          case Right(total) =>
            if rest.size < total.toLong then Right((acc, rest))
            else
              codec.decode(rest.take(total.toLong).bits) match
                case Attempt.Failure(err)       => Left(err)
                case Attempt.Successful(result) =>
                  loop(acc :+ result.value, rest.drop(total.toLong))

    loop(Vector.empty, buffer)

  /** Turns the segments of one chunk into envelopes, given the bytes of a fragmented envelope still
    * pending from earlier segments. Returns the envelopes and the new pending bytes.
    */
  private def reassemble(
      segments: List[Segment],
      pending: ByteVector,
      maxBodySize: Int
  ): Either[Err, (Vector[Envelope], ByteVector)] =
    segments.foldLeft[Either[Err, (Vector[Envelope], ByteVector)]](Right((Vector.empty, pending))) {
      case (Right((out, pend)), segment) =>
        step(segment, pend, maxBodySize).map { case (found, left) => (out ++ found, left) }
      case (failed, _) => failed
    }

  /** One segment: a self-contained one holds whole envelopes, a fragment extends the pending
    * envelope and completes it when its header's length is reached.
    */
  private def step(
      segment: Segment,
      pending: ByteVector,
      maxBodySize: Int
  ): Either[Err, (Vector[Envelope], ByteVector)] =
    if segment.selfContained then
      if pending.nonEmpty then
        Left(
          Err(
            s"self-contained segment while a fragmented envelope is pending, ${pending.size} bytes so far"
          )
        )
      else if segment.payload.isEmpty then Left(Err("self-contained segment holds no envelope"))
      else parseWhole(segment.payload, maxBodySize).map(found => (found, ByteVector.empty))
    else if segment.payload.isEmpty then Left(Err("fragment segment holds no bytes"))
    else
      val buffer = pending ++ segment.payload
      if buffer.size < FrameHeader.Size.toLong then Right((Vector.empty, buffer))
      else
        FrameHeader.codec
          .decode(buffer.take(FrameHeader.Size.toLong).bits)
          .toEither
          .left
          .map(_.pushContext("fragmented envelope header"))
          .flatMap { result =>
            val header = result.value
            val total  = FrameHeader.Size.toLong + header.length
            checkHeader(header.version, header.length, maxBodySize).flatMap { _ =>
              if buffer.size < total then Right((Vector.empty, buffer))
              else if buffer.size > total then
                Left(
                  Err(
                    s"fragment runs ${buffer.size - total} bytes past the end of its envelope of $total bytes"
                  )
                )
              else
                Envelope
                  .codec(maxBodySize)
                  .decode(buffer.bits)
                  .toEither
                  .left
                  .map(_.pushContext("fragmented envelope"))
                  .map(decoded => (Vector(decoded.value), ByteVector.empty))
            }
          }

  /** Parses the envelopes packed in one self-contained payload; they must fill it exactly. */
  @tailrec
  private def parseWhole(
      bytes: ByteVector,
      maxBodySize: Int,
      acc: Vector[Envelope] = Vector.empty
  ): Either[Err, Vector[Envelope]] =
    if bytes.isEmpty then Right(acc)
    else
      Envelope
        .codec(maxBodySize)
        .decode(bytes.bits)
        .toEither
        .left
        .map(
          _.pushContext("self-contained segment")
        ) match
        case Left(err)     => Left(err)
        case Right(result) =>
          val envelope = result.value
          checkVersion(envelope.version) match
            case Left(err) => Left(err)
            case Right(_)  =>
              parseWhole(
                bytes.drop(FrameHeader.Size.toLong + envelope.body.size),
                maxBodySize,
                acc :+ envelope
              )

  /** A v5 envelope whose length is within the limit. Checked before any body is buffered. */
  private def checkHeader(
      version: ProtocolVersion,
      length: Int,
      maxBodySize: Int
  ): Either[Err, Unit] =
    checkVersion(version).flatMap { _ =>
      if length > maxBodySize then Left(Envelope.tooLarge(length.toLong, maxBodySize))
      else Right(())
    }

  private def checkVersion(version: ProtocolVersion): Either[Err, Unit] =
    if version == ProtocolVersion.V5 then Right(())
    else
      Left(
        Err(
          s"segments carry protocol v5 envelopes only, got a v${version.number} envelope"
        )
      )
