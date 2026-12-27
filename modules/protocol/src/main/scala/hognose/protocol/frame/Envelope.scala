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

import scodec.{Attempt, Codec, DecodeResult, Err, SizeBound}
import scodec.bits.{BitVector, ByteVector}
import scodec.codecs as C
import hognose.protocol.ProtocolVersion

/** A raw frame: header fields plus the still-encoded (and possibly compressed) body. The header
  * `length` is always derived from `body`, so the two cannot disagree.
  */
final case class Envelope(
    version: ProtocolVersion,
    direction: Direction,
    flags: Flags,
    stream: Short,
    opcode: Opcode,
    body: ByteVector
):
  def header: FrameHeader = FrameHeader(version, direction, flags, stream, opcode, body.size.toInt)

object Envelope:
  /** The spec's current frame limit: 256 MB. */
  val DefaultMaxBodySize: Int = 256 * 1024 * 1024

  /** The error for a body of `size` bytes, more than `maxBodySize`. */
  private[hognose] def tooLarge(size: Long, maxBodySize: Int): Err =
    Err(s"frame body of $size bytes exceeds the limit of $maxBodySize")

  /** Header followed by exactly `length` body bytes. Encoding and decoding fail when the body is
    * larger than `maxBodySize`; decoding fails when fewer than `length` bytes follow the header.
    */
  def codec(maxBodySize: Int = DefaultMaxBodySize): Codec[Envelope] = new Codec[Envelope]:
    def sizeBound: SizeBound = SizeBound.atLeast(FrameHeader.Size.toLong * 8)

    def encode(envelope: Envelope): Attempt[BitVector] =
      if envelope.body.size > maxBodySize then
        Attempt.failure(tooLarge(envelope.body.size, maxBodySize))
      else Attempt.successful((FrameHeader.bytes(envelope.header) ++ envelope.body).bits)

    def decode(bits: BitVector): Attempt[DecodeResult[Envelope]] =
      FrameHeader.codec.decode(bits).flatMap { case DecodeResult(header, rest) =>
        val length = header.length
        if length > maxBodySize then Attempt.failure(tooLarge(length.toLong, maxBodySize))
        else if rest.size < length.toLong * 8 then
          Attempt.failure(
            Err(
              s"frame body truncated: header announces $length bytes, ${rest.size / 8} available"
            )
          )
        else
          C.bytes(length).decode(rest).map { case DecodeResult(body, remainder) =>
            DecodeResult(
              Envelope(
                header.version,
                header.direction,
                header.flags,
                header.stream,
                header.opcode,
                body
              ),
              remainder
            )
          }
      }
