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
import scodec.bits.{BitVector, ByteOrdering, ByteVector}

/** An outer frame of protocol v5 (native_protocol_v5.spec §2), called a segment here to tell it
  * apart from the envelope it carries. After the handshake every byte on a v5 connection is part of
  * a segment.
  *
  * @param payload
  *   at most [[Segment.MaxPayloadSize]] bytes, before compression.
  * @param selfContained
  *   the payload holds one or more whole envelopes. Otherwise it is one fragment of a single
  *   envelope too large for one segment; the fragments follow each other in order.
  */
final case class Segment(payload: ByteVector, selfContained: Boolean)

object Segment:
  /** 2^17^ - 1 bytes: the largest payload a 17-bit length can describe. */
  val MaxPayloadSize: Int = (1 << 17) - 1

  /** Uncompressed header: 3 bytes of length and flags, 3 bytes of CRC24. */
  val HeaderSize: Int = 6

  /** Compressed header: 5 bytes of lengths and flags, 3 bytes of CRC24. */
  val CompressedHeaderSize: Int = 8

  /** The CRC32 after the payload. */
  val TrailerSize: Int = 4

  /** One segment, all integers little-endian (unlike the rest of the protocol).
    *
    * Without a compressor: a 3-byte header `length | selfContained << 17` (bits 18–23 are padding,
    * written as 0 and ignored on read), its CRC24 (`Crc.crc24(header, 3)`) in 3 bytes, the payload,
    * then `Crc.crc32(payload)` in 4 bytes.
    *
    * With a compressor: a 5-byte header `compressedLength | uncompressedLength << 17 |
    * selfContained << 34` (bits 35–39 are padding), its CRC24 (`Crc.crc24(header, 5)`) in 3 bytes,
    * the `compressedLength` bytes on the wire, then the CRC32 of those wire bytes. Encoding
    * compresses the payload and keeps the result only when it is strictly smaller; otherwise it
    * writes the payload as-is with `uncompressedLength` 0, which on decode means "not compressed".
    *
    * Encoding fails for a payload above [[MaxPayloadSize]]. Decoding fails when either CRC does not
    * match, when the input ends early, or when decompression fails.
    */
  def codec(compressor: Option[SegmentCompressor] = None): Codec[Segment] = new Codec[Segment]:
    def sizeBound: SizeBound =
      SizeBound.atLeast(((headerSize(compressor.isDefined) + TrailerSize) * 8).toLong)

    def encode(segment: Segment): Attempt[BitVector] =
      val payload = segment.payload
      if payload.size > MaxPayloadSize.toLong then
        Attempt.failure(
          Err(s"segment payload of ${payload.size} bytes exceeds the limit of $MaxPayloadSize")
        )
      else
        val wire: Attempt[ByteVector] = compressor match
          case None =>
            Attempt.successful(
              assemble(rawHeader(payload.size, segment.selfContained), 3, payload)
            )
          case Some(c) =>
            c.compress(payload).map { compressed =>
              if compressed.size < payload.size then
                assemble(
                  compressedHeader(
                    compressed.size.toInt,
                    payload.size.toInt,
                    segment.selfContained
                  ),
                  5,
                  compressed
                )
              else
                assemble(
                  compressedHeader(payload.size.toInt, 0, segment.selfContained),
                  5,
                  payload
                )
            }
        wire.map(_.bits)

    def decode(bits: BitVector): Attempt[DecodeResult[Segment]] =
      if bits.size % 8 != 0 then
        Attempt.failure(Err(s"segment is not a whole number of bytes: ${bits.size} bits"))
      else
        decodeOne(bits.bytes, compressor).map { case (segment, total) =>
          DecodeResult(segment, bits.drop(total.toLong * 8))
        }

  /** Bytes of the header, CRC24 included: 6 uncompressed, 8 with a compressor. */
  private[frame] def headerSize(compressed: Boolean): Int =
    if compressed then CompressedHeaderSize else HeaderSize

  /** Total wire length of the segment whose header starts `bytes`: header, payload and CRC32. Needs
    * at least [[headerSize]] bytes; fails when the header CRC24 does not match.
    */
  private[frame] def totalLength(bytes: ByteVector, compressed: Boolean): Attempt[Int] =
    parseHeader(bytes, compressed).map(header => header.size + header.wireLength + TrailerSize)

  /** The fields of a header, after its CRC24 has been checked. */
  private final case class Header(
      size: Int,
      wireLength: Int,
      uncompressedLength: Int,
      selfContained: Boolean
  )

  private val LengthMask: Long = (1L << 17) - 1

  /** The low `valueSize` bytes of the header are checked against the CRC24 that follows them. */
  private def parseHeader(bytes: ByteVector, compressed: Boolean): Attempt[Header] =
    val valueSize = if compressed then 5 else 3
    val size      = headerSize(compressed)
    if bytes.size < size then
      Attempt.failure(Err(s"segment header truncated: ${bytes.size} of $size bytes"))
    else
      val value = bytes.take(valueSize.toLong).toLong(signed = false, ByteOrdering.LittleEndian)
      val crc   =
        bytes.slice(valueSize.toLong, size.toLong).toInt(signed = false, ByteOrdering.LittleEndian)
      if crc != Crc.crc24(value, valueSize) then
        Attempt.failure(
          Err(s"segment header CRC24 mismatch: expected ${Crc.crc24(value, valueSize)}, got $crc")
        )
      else if compressed then
        Attempt.successful(
          Header(
            size,
            (value & LengthMask).toInt,
            ((value >>> 17) & LengthMask).toInt,
            ((value >>> 34) & 1L) == 1L
          )
        )
      else
        Attempt.successful(
          Header(size, (value & LengthMask).toInt, 0, ((value >>> 17) & 1L) == 1L)
        )

  /** Decodes the segment at the start of `bytes`, returning it with its total wire length. */
  private def decodeOne(
      bytes: ByteVector,
      compressor: Option[SegmentCompressor]
  ): Attempt[(Segment, Int)] =
    parseHeader(bytes, compressor.isDefined).flatMap { header =>
      val total = header.size + header.wireLength + TrailerSize
      if bytes.size < total.toLong then
        Attempt.failure(
          Err(s"segment truncated: header announces $total bytes, ${bytes.size} available")
        )
      else
        val wire     = bytes.slice(header.size.toLong, (header.size + header.wireLength).toLong)
        val expected = bytes.slice((header.size + header.wireLength).toLong, total.toLong)
        val crc      = expected.toInt(signed = true, ByteOrdering.LittleEndian)
        if crc != Crc.crc32(wire) then
          Attempt.failure(
            Err(s"segment CRC32 mismatch: expected ${Crc.crc32(wire)}, got $crc")
          )
        else
          val payload = compressor match
            case Some(c) if header.uncompressedLength != 0 =>
              c.decompress(wire, header.uncompressedLength).flatMap { plain =>
                if plain.size == header.uncompressedLength.toLong then Attempt.successful(plain)
                else
                  Attempt.failure(
                    Err(
                      s"decompressed segment has ${plain.size} bytes, header announces ${header.uncompressedLength}"
                    )
                  )
              }
            case _ => Attempt.successful(wire)
          payload.map(bytes => (Segment(bytes, header.selfContained), total))
    }

  private def rawHeader(length: Long, selfContained: Boolean): Long =
    length | (if selfContained then 1L << 17 else 0L)

  private def compressedHeader(
      compressedLength: Int,
      uncompressedLength: Int,
      selfContained: Boolean
  ): Long =
    compressedLength.toLong | (uncompressedLength.toLong << 17) | (if selfContained then 1L << 34
                                                                   else 0L)

  /** Header value, its CRC24, the wire payload and its CRC32, all little-endian. */
  private def assemble(headerValue: Long, valueSize: Int, wire: ByteVector): ByteVector =
    ByteVector.fromLong(headerValue, valueSize, ByteOrdering.LittleEndian) ++
      ByteVector.fromInt(Crc.crc24(headerValue, valueSize), 3, ByteOrdering.LittleEndian) ++
      wire ++
      ByteVector.fromInt(Crc.crc32(wire), 4, ByteOrdering.LittleEndian)
