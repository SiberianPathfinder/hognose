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

import cats.effect.IO
import fs2.{Chunk, Stream}
import scodec.Attempt
import scodec.bits.*
import hognose.protocol.{CodecAssertions, ProtocolException}
import hognose.protocol.ProtocolVersion.{V4, V5}

/** Byte-exact v5 segment vectors, computed with the algorithms of Cassandra 5.0
  * (`org.apache.cassandra.net.Crc`, `FrameEncoderCrc`, `FrameEncoderLZ4`) from
  * native_protocol_v5.spec §2. Do not edit to make an implementation pass: if a vector here
  * disagrees with the code, the code is wrong.
  */
class SegmentGoldenSuite extends munit.CatsEffectSuite with CodecAssertions:

  private def bytes(hex: String): ByteVector =
    ByteVector.fromValidHex(hex.filterNot(_.isWhitespace))

  /** Compresses a run of one repeated byte to that byte; leaves anything else as it is. */
  private object RepeatCompressor extends SegmentCompressor:
    val name                                         = "repeat"
    def compress(b: ByteVector): Attempt[ByteVector] =
      Attempt.successful(if b.nonEmpty && b.toArray.forall(_ == b(0)) then b.take(1) else b)
    def decompress(b: ByteVector, uncompressedLength: Int): Attempt[ByteVector] =
      if b.size == 1 then Attempt.successful(ByteVector.fill(uncompressedLength.toLong)(b(0)))
      else Attempt.failure(scodec.Err("not a run"))

  /** OPTIONS request on `stream`: `05 00 <stream> 05 00000000`. */
  private def options(stream: Int): Envelope =
    Envelope(V5, Direction.Request, Flags.empty, stream.toShort, Opcode.Options, ByteVector.empty)

  private val e1 = bytes("050000010500000000")
  private val e2 = bytes("050000020500000000")

  /** A QUERY envelope of exactly `size` encoded bytes (9 header bytes plus the body). */
  private def query(stream: Int, size: Int): Envelope =
    Envelope(
      V5,
      Direction.Request,
      Flags.empty,
      stream.toShort,
      Opcode.Query,
      ByteVector.fill((size - 9).toLong)(0x61)
    )

  private def encoded(envelope: Envelope): ByteVector =
    Envelope.codec().encode(envelope).require.bytes

  private val Max = Segment.MaxPayloadSize

  // ---- checksums ----------------------------------------------------------------------------

  test("CRC24 over the low bytes, least significant first"):
    assertEquals(Crc.crc24(0x020009L, 3), 0xc1c8a4)
    assertEquals(Crc.crc24(0L, 3), 0x7de777)
    assertEquals(Crc.crc24(0x0123456789L, 5), 0x15f28c)

  test("CRC32 is seeded with FA 2D 55 CA"):
    assertEquals(Crc.crc32(ByteVector.empty), 0x44777ed3)
    assertEquals(Crc.crc32(hex"aa"), 0xfb9f516b)
    assertEquals(Crc.crc32(ByteVector("123456789".getBytes("US-ASCII"))), 0xe2a261a7)

  // ---- uncompressed segments ----------------------------------------------------------------

  test("segment: little-endian header, CRC24, payload, CRC32"):
    assertGolden(Segment.codec(), Segment(e1, true), "090002 a4c8c1 050000010500000000 b5557486")
    assertGolden(Segment.codec(), Segment(hex"aa", false), "010000 6f8715 aa 6b519ffb")
    assertGolden(Segment.codec(), Segment(ByteVector.empty, true), "000002 6a36c4 d37e7744")

  test("segment: corrupt CRCs and truncated input are rejected"):
    assertDecodeFails(Segment.codec(), "090002 a4c8c0 050000010500000000 b5557486")
    assertDecodeFails(Segment.codec(), "090002 a4c8c1 050000010500000000 b5557487")
    assertDecodeFails(Segment.codec(), "090002 a4c8c1 050000010500000000 b55574")
    assertDecodeFails(Segment.codec(), "090002 a4c8")

  test("segment: the payload is at most 2^17 - 1 bytes"):
    val largest = Segment(ByteVector.fill(Max.toLong)(1), false)
    assertEquals(Segment.codec().encode(largest).map(_.bytes.size), Attempt.successful(Max + 10L))
    assertEncodeFails(Segment.codec(), Segment(ByteVector.fill(Max + 1L)(1), false))

  // ---- compressed segments ------------------------------------------------------------------

  private val compressed = Segment.codec(Some(RepeatCompressor))

  test("compressed segment: 5-byte header with both lengths, CRC32 over the wire bytes"):
    assertGolden(compressed, Segment(hex"000000000000000000", true), "01001200049a588c 00 9d1b9ccd")

  test("compressed segment: incompressible payload is sent as-is with uncompressed length 0"):
    assertGolden(compressed, Segment(hex"0102", true), "02000000044ac64a 0102 02cc64ab")
    assertGolden(compressed, Segment(hex"0102", false), "02000000007b2bae 0102 02cc64ab")

  test("compressed segment: corrupt header CRC is rejected"):
    assertDecodeFails(compressed, "01001200049a588d 00 9d1b9ccd")

  // ---- packing ------------------------------------------------------------------------------

  test("pack: small envelopes share one self-contained segment"):
    assertEquals(
      SegmentStream.pack(List(options(1), options(2))),
      Attempt.successful(List(Segment(e1 ++ e2, true)))
    )
    assertEquals(SegmentStream.pack(Nil), Attempt.successful(Nil))

  test("pack: a large envelope is cut into fragments of its own"):
    val big      = query(3, Max + 10)
    val bigBytes = encoded(big)
    assertEquals(
      SegmentStream.pack(List(options(1), big, options(2))),
      Attempt.successful(
        List(
          Segment(e1, true),
          Segment(bigBytes.take(Max.toLong), false),
          Segment(bigBytes.drop(Max.toLong), false),
          Segment(e2, true)
        )
      )
    )

  test("pack: an envelope of exactly the maximum size is self-contained, and closes the segment"):
    val fit = query(3, Max)
    assertEquals(
      SegmentStream.pack(List(fit, options(1))),
      Attempt.successful(List(Segment(encoded(fit), true), Segment(e1, true)))
    )
    assertEquals(
      SegmentStream.pack(List(options(1), fit)),
      Attempt.successful(List(Segment(e1, true), Segment(encoded(fit), true)))
    )

  test("pack: v4 envelopes and oversized bodies are rejected"):
    assert(SegmentStream.pack(List(options(1).copy(version = V4))).isFailure)
    assert(SegmentStream.pack(List(query(1, 14)), maxBodySize = 4).isFailure)

  // ---- streams ------------------------------------------------------------------------------

  private def run[A](stream: Stream[IO, A]): IO[List[A]] = stream.compile.toList

  private def fromSegments(segments: Segment*): Stream[IO, Envelope] =
    Stream.emits(segments).covary[IO].through(SegmentStream.envelopes[IO]())

  private def failsWithProtocolException[A](stream: Stream[IO, A]): IO[Unit] =
    run(stream).attempt.map {
      case Left(_: ProtocolException) => ()
      case other                      => fail(s"expected a ProtocolException, got $other")
    }

  test("encode: small envelopes become one segment"):
    assertEquals(
      SegmentStream.encode(List(options(1), options(2))),
      Attempt.successful(bytes("120002 f6cbcf 050000010500000000050000020500000000 17044de6"))
    )

  test("decoder: segments are found however the bytes are chunked"):
    val wire = bytes("090002 a4c8c1 050000010500000000 b5557486 010000 6f8715 aa 6b519ffb")
    Stream
      .chunk(Chunk.byteVector(wire))
      .covary[IO]
      .chunkLimit(1)
      .unchunks
      .through(SegmentStream.decoder[IO]())
      .compile
      .toList
      .map(segments => assertEquals(segments, List(Segment(e1, true), Segment(hex"aa", false))))

  test("decoder: a corrupt CRC or a stream ending inside a segment fails"):
    failsWithProtocolException(
      Stream
        .chunk(Chunk.byteVector(bytes("090002 a4c8c0 050000010500000000 b5557486")))
        .through(SegmentStream.decoder[IO]())
    ) >>
      failsWithProtocolException(
        Stream
          .chunk(Chunk.byteVector(bytes("090002 a4c8c1 0500")))
          .through(SegmentStream.decoder[IO]())
      )

  test("envelopes: a self-contained segment yields every envelope in it"):
    run(fromSegments(Segment(e1 ++ e2, true))).map(assertEquals(_, List(options(1), options(2))))

  test("envelopes: fragments are reassembled into one envelope"):
    val big      = query(3, Max + 10)
    val bigBytes = encoded(big)
    run(
      fromSegments(
        Segment(e1, true),
        Segment(bigBytes.take(Max.toLong), false),
        Segment(bigBytes.drop(Max.toLong), false),
        Segment(e2, true)
      )
    ).map(assertEquals(_, List(options(1), big, options(2))))

  test("envelopes: malformed segment sequences fail the stream"):
    val bigBytes = encoded(query(3, Max + 10))
    val first    = Segment(bigBytes.take(Max.toLong), false)
    List(
      // a partial envelope at the end of a self-contained segment
      fromSegments(Segment(e1 ++ hex"05", true)),
      // an empty self-contained segment
      fromSegments(Segment(ByteVector.empty, true)),
      // an empty fragment
      fromSegments(Segment(ByteVector.empty, false)),
      // a self-contained segment while a fragment is pending
      fromSegments(first, Segment(e1, true)),
      // the stream ends with a fragment pending
      fromSegments(first),
      // the last fragment goes past the envelope's length
      fromSegments(first, Segment(bigBytes.drop(Max.toLong) ++ hex"00", false)),
      // a v4 envelope
      fromSegments(Segment(bytes("040000010500000000"), true)),
      // a body above maxBodySize
      Stream(Segment(encoded(query(1, 14)), true))
        .covary[IO]
        .through(SegmentStream.envelopes[IO](maxBodySize = 4))
    ).foldLeft(IO.unit)((acc, stream) => acc >> failsWithProtocolException(stream))
