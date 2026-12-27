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

import scodec.bits.*

/** LZ4 blocks taken apart by hand from `lz4_Block_format.md`, and the rules of the end of a block
  * that Cassandra's `LZ4FastDecompressor` relies on. Do not edit to make an implementation pass: if
  * a vector here disagrees with the code, the code is wrong.
  */
class Lz4GoldenSuite extends munit.FunSuite:
  import Lz4GoldenSuite.*

  private def bytes(hex: String): ByteVector =
    ByteVector.fromValidHex(hex.filterNot(_.isWhitespace))

  private def ascii(text: String): ByteVector = ByteVector(text.getBytes("US-ASCII"))

  private def a(n: Int): ByteVector = ByteVector.fill(n.toLong)(0x61)

  private def decodes(block: String, length: Int, expected: ByteVector)(using munit.Location) =
    assertEquals(Lz4.decompress(bytes(block), length).toEither, Right(expected))

  private def fails(block: String, length: Int)(using munit.Location) =
    val result = Lz4.decompress(bytes(block), length)
    assert(result.isFailure, s"expected $block with length $length to fail, got $result")

  // ---- decompression ------------------------------------------------------------------------

  test("one token with zero literals is the empty block"):
    decodes("00", 0, ByteVector.empty)

  test("literals only: the high nibble is their length"):
    decodes("50 68656c6c6f", 5, ascii("hello"))

  test("a match copies from offset bytes back and may overlap what it writes"):
    // literals "abc", offset 3, match length 4 + 5 = 9, then the last literals "hello"
    decodes("35 616263 0300 50 68656c6c6f", 17, ascii("abcabcabcabchello"))

  test("a literal length of 15 or more continues in the next bytes"):
    decodes("f0 00" + "61" * 15, 15, a(15))
    decodes("f0 05" + "61" * 20, 20, a(20))
    // 15 + 255 + 0
    decodes("f0 ff 00" + "61" * 270, 270, a(270))

  test("a match length of 19 or more continues in the next bytes"):
    // literal "a", offset 1, match length 4 + 15 + 255 + 1 = 275, then "hello"
    decodes("1f 61 0100 ff 01 50 68656c6c6f", 281, a(276) ++ ascii("hello"))

  test("a block may end right after a match"):
    // literal "a", offset 1, match length 4 + 15 + 7 = 26
    decodes("1f 61 0100 07", 27, a(27))

  test("bad blocks fail"):
    fails("", 0)                          // no token
    fails("10 61 0000 50 68656c6c6f", 10) // offset 0
    fails("10 61 0200 50 68656c6c6f", 10) // offset 2 with one byte of output
    fails("50 6865", 5)                   // literals cut off
    fails("10 61 01", 5)                  // offset cut off
    fails("f0", 15)                       // literal length cut off
    fails("f0 ff", 270)                   // literal length cut off after 255
    fails("1f 61 0100 ff", 281)           // match length cut off after 255
    fails("50 68656c6c6f", 4)             // literals beyond the length
    fails("1f 61 0100 07", 10)            // match beyond the length
    fails("50 68656c6c6f", 6)             // output short of the length
    fails("00", -1)                       // negative length

  // ---- compression --------------------------------------------------------------------------

  test("empty input compresses to the empty block"):
    assertEquals(Lz4.compress(ByteVector.empty), bytes("00"))

  test("inputs under 13 bytes are all literals"):
    assertEquals(Lz4.compress(ascii("hello")), bytes("50 68656c6c6f"))
    assertEquals(Lz4.compress(ascii("abcabcabcabc")), bytes("c0 616263616263616263616263"))

  test("a run: one literal, a match up to 5 bytes before the end, 5 literals"):
    // the match starts at 1 and may extend to 32 - 5 = 27: length 26 = 4 + 15 + 7
    assertEquals(Lz4.compress(a(32)), bytes("1f 61 0100 07 50 6161616161"))

  test("compressed blocks keep the end-of-block rules and decompress to the input"):
    samples.foreach { (label, input) =>
      val block = Lz4.compress(input)
      assertEquals(violations(block, input.size.toInt), Nil, label)
      assert(
        block.size <= Lz4.maxCompressedLength(input.size.toInt).toLong,
        s"$label: ${block.size} bytes is above the bound"
      )
      assertEquals(Lz4.decompress(block, input.size.toInt).toEither, Right(input), label)
    }

  test("repetitive input shrinks"):
    val text = ascii("SELECT * FROM ks.table WHERE id = ? AND name = ?; " * 200)
    assert(Lz4.compress(text).size < text.size / 10, "expected at least 10:1 on repeated text")

  // ---- envelope and segment compressors -------------------------------------------------------

  test("v4: the uncompressed length as a big-endian int, then the block"):
    assertEquals(Lz4.compressor.name, "lz4")
    assertEquals(
      Lz4.compressor.compress(ascii("hello")).toEither,
      Right(bytes("00000005 50 68656c6c6f"))
    )
    assertEquals(Lz4.compressor.compress(ByteVector.empty).toEither, Right(bytes("00000000 00")))
    assertEquals(
      Lz4.compressor.decompress(bytes("00000005 50 68656c6c6f")).toEither,
      Right(ascii("hello"))
    )
    assertEquals(Lz4.compressor.decompress(bytes("00000000 00")).toEither, Right(ByteVector.empty))

  test("v4: bad lengths fail"):
    assert(Lz4.compressor.decompress(bytes("000000")).isFailure, "no room for the length")
    assert(Lz4.compressor.decompress(bytes("ffffffff 00")).isFailure, "negative length")
    // one byte of block cannot expand to 256 bytes
    assert(Lz4.compressor.decompress(bytes("00000100 00")).isFailure, "length above 255x")
    assert(Lz4.compressor.decompress(bytes("7fffffff 00")).isFailure, "huge length")
    assert(Lz4.compressor.decompress(bytes("00000006 50 68656c6c6f")).isFailure, "wrong length")

  test("v4: a length above the limit fails before the block is read"):
    val hello = bytes("00000005 50 68656c6c6f")
    assertEquals(Lz4.compressor.decompress(hello, maxLength = 5).toEither, Right(ascii("hello")))
    assert(Lz4.compressor.decompress(hello, maxLength = 4).isFailure)
    // within 255 times the block, so only the limit stops a 255 MB allocation
    val huge = ByteVector.fromInt(255 * 1024 * 1024) ++ ByteVector.fill(1024 * 1024)(0)
    assert(Lz4.compressor.decompress(huge, maxLength = 1024).isFailure)

  test("v5: a bare block, the length comes from the segment header"):
    assertEquals(Lz4.segmentCompressor.name, "lz4")
    assertEquals(
      Lz4.segmentCompressor.compress(ascii("hello")).toEither,
      Right(bytes("50 68656c6c6f"))
    )
    assertEquals(
      Lz4.segmentCompressor.decompress(bytes("50 68656c6c6f"), 5).toEither,
      Right(ascii("hello"))
    )
    assert(Lz4.segmentCompressor.decompress(bytes("50 68656c6c6f"), 6).isFailure)

object Lz4GoldenSuite:

  /** How `block` breaks the rules for an input of `length` bytes, empty when it keeps them: it
    * parses, every offset is in 1 to the output so far, the block ends with a literals-only
    * sequence, the last 5 bytes are literals, and every match starts at least 12 bytes before the
    * end.
    */
  def violations(block: ByteVector, length: Int): List[String] =
    val in = block.toArray

    def unsigned(i: Int): Int = in(i) & 0xff

    /** Adds the length bytes from `j` on to `length`: (length, next index), or None if cut off. */
    @annotation.tailrec
    def more(length: Int, j: Int): Option[(Int, Int)] =
      if j >= in.length then None
      else if unsigned(j) == 255 then more(length + 255, j + 1)
      else Some((length + unsigned(j), j + 1))

    /** The length whose nibble is `base` and whose extra bytes start at `i`. */
    def extend(base: Int, i: Int): Option[(Int, Int)] =
      if base < 15 then Some((base, i)) else more(base, i)

    @annotation.tailrec
    def loop(i: Int, out: Int, problems: List[String]): List[String] =
      if i >= in.length then "the block does not end with a literals-only sequence" :: problems
      else
        val token = unsigned(i)
        extend(token >>> 4, i + 1) match
          case None                    => "a literal length is cut off" :: problems
          case Some((literals, start)) =>
            val afterLiterals = start + literals
            val outLiterals   = out + literals
            if afterLiterals > in.length then "literals are cut off" :: problems
            else if afterLiterals == in.length then
              val tail =
                if outLiterals != length then List(s"the output is $outLiterals bytes, not $length")
                else if length >= 5 && literals < 5 && out > 0 then
                  List(s"the block ends with $literals literals, fewer than 5")
                else Nil
              tail ++ problems
            else if afterLiterals + 2 > in.length then "an offset is cut off" :: problems
            else
              val offset = unsigned(afterLiterals) | (unsigned(afterLiterals + 1) << 8)
              extend(token & 0x0f, afterLiterals + 2) match
                case None               => "a match length is cut off" :: problems
                case Some((code, next)) =>
                  val matchLength = code + 4
                  val found       = List(
                    Option.when(offset == 0 || offset > outLiterals)(
                      s"offset $offset at output $outLiterals"
                    ),
                    Option.when(outLiterals > length - 12)(
                      s"a match starts at $outLiterals, less than 12 bytes before the end $length"
                    ),
                    Option.when(outLiterals + matchLength > length - 5)(
                      s"a match ends at ${outLiterals + matchLength}, inside the last 5 bytes of $length"
                    )
                  ).flatten
                  loop(next, outLiterals + matchLength, found ++ problems)

    if in.isEmpty then List("the block is empty") else loop(0, 0, Nil).reverse

  /** Inputs for the end-of-block rules: lengths around the 13-byte limit, runs, text, noise, and
    * text longer than the 64 KiB window.
    */
  val samples: List[(String, ByteVector)] =
    val random                    = new scala.util.Random(20261018L)
    def noise(n: Int): ByteVector = ByteVector(Array.fill(n)(random.nextInt(256).toByte))
    val sentence                  = "the quick brown fox jumps over the lazy dog "
    def text(n: Int): ByteVector  = ByteVector(
      (sentence * (n / sentence.length + 1)).take(n).getBytes("US-ASCII")
    )
    val runs  = (0 to 40).toList.map(n => s"run of $n" -> ByteVector.fill(n.toLong)(0x61))
    val texts = List(13, 14, 16, 17, 20, 64, 1000, 70000, 200000).map(n => s"text of $n" -> text(n))
    val noises = List(13, 100, 5000, 70000).map(n => s"noise of $n" -> noise(n))
    val mixed  = List(
      "noise then text"       -> (noise(3000) ++ text(3000)),
      "text then noise"       -> (text(3000) ++ noise(3000)),
      "text, noise, its copy" -> { val n = noise(500); text(100) ++ n ++ text(70000) ++ n },
      "two-byte pattern"      -> ByteVector(
        Array.tabulate(300)(i => (if i % 2 == 0 then 0x61 else 0x62).toByte)
      ),
      "ends in a run" -> (noise(100) ++ ByteVector.fill(100)(0x7a)),
      "zeros"         -> ByteVector.fill(100000)(0)
    )
    runs ++ texts ++ noises ++ mixed
