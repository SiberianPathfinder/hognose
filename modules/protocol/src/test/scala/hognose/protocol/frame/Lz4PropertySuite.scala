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

import munit.ScalaCheckSuite
import net.jpountz.lz4.LZ4Factory
import org.scalacheck.Gen
import org.scalacheck.Prop.{forAll, propBoolean}
import scodec.bits.ByteVector

import java.util.Random
import scala.util.Try

/** Properties of the pure-Scala LZ4 block format, checked against `lz4-java` (the pure-Java
  * `safeInstance`): our blocks read by its decompressors, its blocks read by ours, the v4 and v5
  * wrappers, and corrupted blocks, which must never throw.
  */
class Lz4PropertySuite extends ScalaCheckSuite:

  private val factory        = LZ4Factory.safeInstance()
  private val safe           = factory.safeDecompressor()
  private val fast           = factory.fastDecompressor()
  private val fastCompressor = factory.fastCompressor()
  private val highCompressor = factory.highCompressor()

  private val vocabulary = Vector(
    "select",
    "from",
    "where",
    "the",
    "quick",
    "brown",
    "fox",
    "ks",
    "table",
    "id",
    ",",
    "=",
    "?",
    "1",
    "42",
    "name",
    "value",
    "\n"
  )

  /** Uniformly random bytes. */
  private def noise(size: Int, seed: Long): ByteVector =
    val array = new Array[Byte](size)
    new Random(seed).nextBytes(array)
    ByteVector(array)

  /** A few symbols, a short chunk repeated, and the occasional other symbol. */
  private def repetitive(size: Int, seed: Long): ByteVector =
    val random  = new Random(seed)
    val symbols = Array.fill(1 + random.nextInt(4))(random.nextInt(256).toByte)
    val chunk   = Array.fill(1 + random.nextInt(200))(symbols(random.nextInt(symbols.length)))
    ByteVector(
      Array.tabulate(size) { i =>
        if random.nextInt(50) == 0 then symbols(random.nextInt(symbols.length))
        else chunk(i % chunk.length)
      }
    )

  /** Words from a small vocabulary, separated by spaces. */
  private def text(words: Int, seed: Long): ByteVector =
    val random = new Random(seed)
    val line   = Array.fill(words)(vocabulary(random.nextInt(vocabulary.length))).mkString(" ")
    ByteVector(line.getBytes("UTF-8"))

  private val seed: Gen[Long] = Gen.long

  /** Mostly inputs of up to 3000 bytes, of every kind. */
  private val small: Gen[ByteVector] = Gen.frequency(
    3 -> (for
      size <- Gen.choose(0, 3000)
      s    <- seed
    yield noise(size, s)),
    3 -> (for
      size <- Gen.choose(0, 3000)
      s    <- seed
    yield repetitive(size, s)),
    3 -> (for
      words <- Gen.choose(0, 600)
      s     <- seed
    yield text(words, s))
  )

  /** Occasionally inputs beyond the 64 KiB window. */
  private val large: Gen[ByteVector] = for
    size <- Gen.choose(65536, 300 * 1024)
    s    <- seed
    kind <- Gen.choose(0, 2)
  yield kind match
    case 0 => noise(size, s)
    case 1 => repetitive(size, s)
    case _ => text(size / 6, s)

  private val input: Gen[ByteVector] = Gen.frequency(24 -> small, 1 -> large)

  /** Our block decompresses with `LZ4SafeDecompressor` to `original`. */
  private def safeReads(block: ByteVector, original: ByteVector): Boolean =
    val out = new Array[Byte](original.size.toInt)
    val n   = safe.decompress(block.toArray, 0, block.size.toInt, out, 0, out.length)
    n == out.length && ByteVector(out) == original

  /** Our block decompresses with `LZ4FastDecompressor` to `original`, reading all of it. */
  private def fastReads(block: ByteVector, original: ByteVector): Boolean =
    val out  = new Array[Byte](original.size.toInt)
    val read = fast.decompress(block.toArray, 0, out, 0, out.length)
    read == block.size && ByteVector(out) == original

  property("decompress(compress(x)) gives back x") {
    forAll(input) { x =>
      Lz4.decompress(Lz4.compress(x), x.size.toInt).toEither == Right(x)
    }
  }

  property("compressed blocks keep the end-of-block rules and the size bound") {
    forAll(input) { x =>
      val block      = Lz4.compress(x)
      val violations = Lz4GoldenSuite.violations(block, x.size.toInt)
      (violations.isEmpty :| violations.mkString("; ")) &&
      (block.size <= Lz4.maxCompressedLength(x.size.toInt).toLong) :|
        s"${block.size} bytes is above the bound"
    }
  }

  property("our blocks decompress with lz4-java's safe and fast decompressors") {
    forAll(input) { x =>
      val block = Lz4.compress(x)
      safeReads(block, x) && fastReads(block, x)
    }
  }

  property("lz4-java's fast and high compressors produce blocks that we decompress") {
    forAll(input) { x =>
      val fastBlock = ByteVector(fastCompressor.compress(x.toArray))
      val highBlock = ByteVector(highCompressor.compress(x.toArray))
      (Lz4.decompress(fastBlock, x.size.toInt).toEither == Right(x)) :| "fast compressor" &&
      (Lz4.decompress(highBlock, x.size.toInt).toEither == Right(x)) :| "high compressor"
    }
  }

  property("the v4 envelope and the v5 segment compressor round-trip") {
    forAll(input) { x =>
      val envelope = Lz4.compressor.compress(x).flatMap(Lz4.compressor.decompress(_))
      val segment  = Lz4.segmentCompressor
        .compress(x)
        .flatMap(block => Lz4.segmentCompressor.decompress(block, x.size.toInt))
      (envelope.toEither == Right(x)) :| "v4 envelope" &&
      (segment.toEither == Right(x)) :| "v5 segment"
    }
  }

  property("corrupted or truncated blocks give a result and never throw") {
    forAll(input, seed) { (x, s) =>
      val block     = Lz4.compress(x).toArray
      val random    = new Random(s)
      val corrupted =
        if random.nextBoolean() then
          val i    = random.nextInt(block.length)
          val flip = (1 + random.nextInt(255)).toByte
          ByteVector(block.updated(i, (block(i) ^ flip).toByte))
        else ByteVector(block).take(random.nextInt(block.length).toLong)
      Try(Lz4.decompress(corrupted, x.size.toInt)).isSuccess
    }
  }
