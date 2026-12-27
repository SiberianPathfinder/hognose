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
import cats.effect.unsafe.implicits.global
import fs2.{Chunk, Stream}
import munit.ScalaCheckSuite
import org.scalacheck.{Arbitrary, Gen}
import org.scalacheck.Prop.forAll
import scodec.{Attempt, Codec, DecodeResult, Err}
import scodec.bits.ByteVector
import hognose.protocol.Generators
import hognose.protocol.ProtocolVersion.V5

import java.util.zip.CRC32

/** Properties of v5 segments: codec roundtrips, the checksum against `java.util.zip.CRC32`,
  * packing, and the streams under random chunking.
  */
class SegmentPropertySuite extends ScalaCheckSuite:

  private val Max = Segment.MaxPayloadSize

  /** Drops trailing zero bytes on compression. A real but tiny compressor, so both segment layouts
    * and the fallback to an uncompressed payload are exercised.
    */
  private object ZeroTail extends SegmentCompressor:
    val name = "zero-tail"

    def compress(bytes: ByteVector): Attempt[ByteVector] =
      Attempt.successful(bytes.reverse.dropWhile(_ == 0).reverse)

    def decompress(bytes: ByteVector, uncompressedLength: Int): Attempt[ByteVector] =
      if bytes.size > uncompressedLength.toLong then
        Attempt.failure(Err(s"${bytes.size} compressed bytes cannot expand to $uncompressedLength"))
      else Attempt.successful(bytes ++ ByteVector.fill(uncompressedLength.toLong - bytes.size)(0))

  /** Mostly small payloads with trailing zeros, sometimes the maximum size. */
  private val payload: Gen[ByteVector] = Gen.frequency(
    9 -> (for
      bytes <- Generators.byteVector
      zeros <- Gen.choose(0, 40)
    yield bytes ++ ByteVector.fill(zeros.toLong)(0)),
    1 -> (for
      size <- Gen.oneOf(Max, Max - 1, Max / 2)
      fill <- Arbitrary.arbByte.arbitrary
    yield ByteVector.fill(size.toLong)(fill))
  )

  private val compressorChoice: Gen[Option[SegmentCompressor]] =
    Gen.oneOf[Option[SegmentCompressor]](None, Some(ZeroTail))

  /** A v5 envelope, almost always small. */
  private val smallOrLargeEnvelope: Gen[Envelope] = Gen.frequency(
    49 -> Generators.v5Envelope,
    1  -> (for
      stream <- Arbitrary.arbShort.arbitrary
      size   <- Gen.choose(Max, Max + 2000)
      fill   <- Arbitrary.arbByte.arbitrary
    yield Envelope(
      V5,
      Direction.Request,
      Flags.empty,
      stream,
      Opcode.Query,
      ByteVector.fill(size.toLong)(fill)
    ))
  )

  /** True when the segment encodes, decodes back to itself and leaves no bytes behind. */
  private def roundTrips(codec: Codec[Segment], segment: Segment): Boolean =
    codec.encode(segment).flatMap(codec.decode) match
      case Attempt.Successful(DecodeResult(value, remainder)) =>
        value == segment && remainder.isEmpty
      case Attempt.Failure(_) => false

  /** Cuts `bytes` into pieces of the given sizes, cycling through them, one byte at minimum each.
    */
  private def chunked(bytes: ByteVector, sizes: List[Int]): Stream[IO, Byte] =
    val cycle =
      if sizes.isEmpty then LazyList(Int.MaxValue) else LazyList.continually(sizes).flatten
    Stream
      .unfold((bytes, cycle)) { case (rest, lengths) =>
        if rest.isEmpty then None
        else
          val n = math.max(lengths.head, 1).toLong
          Some((Chunk.byteVector(rest.take(n)), (rest.drop(n), lengths.tail)))
      }
      .covary[IO]
      .flatMap(chunk => Stream.chunk(chunk))

  /** The checksum of `bytes` as `java.util.zip.CRC32` computes it, seeded as Cassandra does. */
  private def referenceCrc32(bytes: ByteVector): Int =
    val reference = new CRC32()
    reference.update(Array[Byte](0xfa.toByte, 0x2d, 0x55, 0xca.toByte))
    reference.update(bytes.toArray)
    reference.getValue.toInt

  /** Packs the envelopes and reads them back through [[SegmentStream.envelopes]]. */
  private def unpacked(envelopes: List[Envelope]): IO[List[Envelope]] =
    SegmentStream.pack(envelopes) match
      case Attempt.Successful(segments) =>
        Stream
          .emits(segments)
          .covary[IO]
          .through(SegmentStream.envelopes[IO]())
          .compile
          .toList
      case Attempt.Failure(err) => IO.raiseError(new AssertionError(err.messageWithContext))

  /** Encodes the envelopes three at a time, re-chunks the bytes, and decodes them again. */
  private def throughWire(
      envelopes: List[Envelope],
      compressor: Option[SegmentCompressor],
      sizes: List[Int]
  ): IO[List[Envelope]] =
    envelopes
      .grouped(3)
      .map(SegmentStream.encode(_, compressor))
      .foldLeft(Attempt.successful(ByteVector.empty)) { (acc, bytes) =>
        acc.flatMap(before => bytes.map(before ++ _))
      } match
      case Attempt.Successful(wire) =>
        chunked(wire, sizes)
          .through(SegmentStream.decoder[IO](compressor))
          .through(SegmentStream.envelopes[IO]())
          .compile
          .toList
      case Attempt.Failure(err) => IO.raiseError(new AssertionError(err.messageWithContext))

  property("segments roundtrip without a compressor"):
    forAll(payload, Arbitrary.arbBool.arbitrary) { (bytes, selfContained) =>
      roundTrips(Segment.codec(), Segment(bytes, selfContained))
    }

  property("segments roundtrip with a compressor"):
    forAll(payload, Arbitrary.arbBool.arbitrary) { (bytes, selfContained) =>
      roundTrips(Segment.codec(Some(ZeroTail)), Segment(bytes, selfContained))
    }

  property("crc32 agrees with java.util.zip.CRC32 seeded with FA 2D 55 CA"):
    forAll(Generators.byteVector) { bytes =>
      Crc.crc32(bytes) == referenceCrc32(bytes)
    }

  property("pack then envelopes gives back the envelopes, large ones fragmented"):
    forAll(Gen.listOf(smallOrLargeEnvelope)) { envelopes =>
      unpacked(envelopes).attempt.unsafeRunSync() == Right(envelopes)
    }

  property("encode, random re-chunking, decoder and envelopes give back the envelopes"):
    forAll(Gen.listOf(smallOrLargeEnvelope), compressorChoice, Gen.listOf(Gen.choose(1, 2000))) {
      (envelopes, compressor, sizes) =>
        throughWire(envelopes, compressor, sizes).attempt.unsafeRunSync() == Right(envelopes)
    }
