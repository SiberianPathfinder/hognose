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

import scodec.{Attempt, Err}
import scodec.bits.ByteVector

/** The LZ4 block format (`lz4_Block_format.md` of the LZ4 project), in plain Scala.
  *
  * A block is a list of sequences. Each sequence is a token byte (high nibble: literal length, low
  * nibble: match length minus 4; the value 15 means that length bytes follow, each added, until one
  * below 255), the literals, then a 2-byte little-endian offset and the match: `matchLength` bytes
  * copied from `offset` bytes back in the output, possibly overlapping what is being written. The
  * last sequence has literals only.
  *
  * The compressor keeps the rules of the end of a block that `LZ4_decompress_fast` (and Cassandra's
  * `LZ4FastDecompressor`) rely on: the last 5 bytes are literals, and the last match starts at
  * least 12 bytes before the end, so inputs under 13 bytes are all literals.
  */
object Lz4:

  /** The largest block [[compress]] can produce for `length` input bytes (`LZ4_compressBound`). */
  def maxCompressedLength(length: Int): Int = length + length / 255 + 16

  /** Compresses `bytes` into one block, greedily, like `LZ4_compress_fast` with acceleration 1: a
    * hash table of 4-byte sequences finds match candidates, the step between probes grows on data
    * that does not compress, and matches are extended backwards over pending literals.
    */
  def compress(bytes: ByteVector): ByteVector =
    val in     = bytes.toArray
    val n      = in.length
    val out    = new Array[Byte](maxCompressedLength(n))
    var anchor = 0
    var op     = 0
    if n >= MinInput then
      val table         = Array.fill(HashSize)(-1)
      val mflimit       = n - MFLimit
      val matchLimit    = n - LastLiterals
      var ip            = 1
      var ref           = 0
      var matchFound    = false
      var finished      = false
      var searchMatchNb = 1 << SkipStrength
      table(hash(in, 0)) = 0
      while !finished do
        if !matchFound then
          if ip > mflimit then finished = true
          else
            val h         = hash(in, ip)
            val candidate = table(h)
            table(h) = ip
            if isMatch(in, candidate, ip) then
              ref = candidate
              matchFound = true
            else
              ip += searchMatchNb >>> SkipStrength
              searchMatchNb += 1
        else
          while ip > anchor && ref > 0 && in(ip - 1) == in(ref - 1) do
            ip -= 1
            ref -= 1
          var p = ip + MinMatch
          var r = ref + MinMatch
          while p < matchLimit && in(p) == in(r) do
            p += 1
            r += 1
          val matchLength = p - ip
          op = putSequence(in, out, op, anchor, ip, matchLength, ip - ref)
          ip += matchLength
          anchor = ip
          matchFound = false
          if ip > mflimit then finished = true
          else
            table(hash(in, ip - 2)) = ip - 2
            val h         = hash(in, ip)
            val candidate = table(h)
            table(h) = ip
            if isMatch(in, candidate, ip) then
              ref = candidate
              matchFound = true
            else
              ip += 1
              searchMatchNb = 1 << SkipStrength
    val end = putSequence(in, out, op, anchor, n, 0, 0)
    ByteVector.view(out).take(end.toLong)

  /** Decompresses `block`, which must expand to exactly `length` bytes. Fails with an `Err` for a
    * zero offset, an offset before the start of the output, a sequence cut off by the end of the
    * block, output beyond `length`, output short of `length`, a negative `length`, and an empty
    * block (a block has at least one token). A block may end after its last literals or after a
    * match.
    */
  def decompress(block: ByteVector, length: Int): Attempt[ByteVector] =
    if length < 0 then Attempt.failure(Err(s"lz4: negative length $length"))
    else if block.isEmpty then
      Attempt.failure(Err("lz4: empty block, a block has at least one token"))
    else
      val in  = block.toArray
      val out = new Array[Byte](length)

      /** Decodes the sequence whose token is at `ip`, which is inside the input, and the ones after
        * it. Returns the output position at the end of the block.
        */
      @annotation.tailrec
      def sequence(ip: Int, op: Int): Either[String, Int] =
        val token = in(ip) & 0xff
        readLength(in, token >>> 4, ip + 1, "literal length") match
          case Left(message)                  => Left(message)
          case Right((literals, afterLength)) =>
            if literals > (in.length - afterLength).toLong then
              Left(s"lz4: literals cut off at input $afterLength")
            else if op + literals > length.toLong then
              Left(s"lz4: $literals literals at output $op run past length $length")
            else
              val count         = literals.toInt
              val opAfterLit    = op + count
              val afterLiterals = afterLength + count
              System.arraycopy(in, afterLength, out, op, count)
              if afterLiterals == in.length then Right(opAfterLit)
              else if afterLiterals + 2 > in.length then
                Left(s"lz4: offset cut off at input $afterLiterals")
              else
                val offset = (in(afterLiterals) & 0xff) | ((in(afterLiterals + 1) & 0xff) << 8)
                if offset == 0 then Left(s"lz4: offset 0 at output $opAfterLit")
                else if offset > opAfterLit then
                  Left(s"lz4: offset $offset at output $opAfterLit, before the start of the output")
                else
                  readLength(in, token & 0x0f, afterLiterals + 2, "match length") match
                    case Left(message)                   => Left(message)
                    case Right((code, afterMatchLength)) =>
                      val matchLength = code + MinMatch
                      if opAfterLit.toLong + matchLength > length.toLong then
                        Left(
                          s"lz4: match of $matchLength at output $opAfterLit run past length $length"
                        )
                      else
                        val m = matchLength.toInt
                        var k = 0
                        while k < m do
                          out(opAfterLit + k) = out(opAfterLit + k - offset)
                          k += 1
                        val opAfterMatch = opAfterLit + m
                        if afterMatchLength == in.length then Right(opAfterMatch)
                        else sequence(afterMatchLength, opAfterMatch)

      sequence(0, 0) match
        case Left(message)  => Attempt.failure(Err(message))
        case Right(written) =>
          if written == length then Attempt.successful(ByteVector.view(out))
          else Attempt.failure(Err(s"lz4: decompressed to $written bytes, expected $length"))

  private val MinMatch: Int       = 4
  private val LastLiterals: Int   = 5
  private val MFLimit: Int        = 12
  private val MinInput: Int       = 13
  private val HashLog: Int        = 12
  private val HashSize: Int       = 1 << HashLog
  private val HashMultiplier: Int = -1640531535
  private val MaxDistance: Int    = 65535
  private val SkipStrength: Int   = 6

  /** The 4 bytes at `p` as a little-endian Int. */
  private def read32(in: Array[Byte], p: Int): Int =
    (in(p) & 0xff) | ((in(p + 1) & 0xff) << 8) | ((in(p + 2) & 0xff) << 16) | ((in(
      p + 3
    ) & 0xff) << 24)

  /** The hash table slot of the 4 bytes at `p`. */
  private def hash(in: Array[Byte], p: Int): Int =
    (read32(in, p) * HashMultiplier) >>> (32 - HashLog)

  /** Whether `candidate`, a table entry (-1 for none), starts a match of the 4 bytes at `ip`. */
  private def isMatch(in: Array[Byte], candidate: Int, ip: Int): Boolean =
    candidate >= 0 && ip - candidate <= MaxDistance && read32(in, candidate) == read32(in, ip)

  /** Writes `extra` as length bytes at `at`: a 255 for each full 255, then the rest. Returns the
    * position after them.
    */
  private def putExtension(out: Array[Byte], at: Int, extra: Int): Int =
    var op   = at
    var rest = extra
    while rest >= 255 do
      out(op) = 255.toByte
      op += 1
      rest -= 255
    out(op) = rest.toByte
    op + 1

  /** Writes one sequence at `at`: the literals `anchor until ip`, then the match of `matchLength`
    * bytes at `offset` back. A `matchLength` of 0 writes the last literals alone. Returns the
    * position after the sequence.
    */
  private def putSequence(
      in: Array[Byte],
      out: Array[Byte],
      at: Int,
      anchor: Int,
      ip: Int,
      matchLength: Int,
      offset: Int
  ): Int =
    val literals  = ip - anchor
    val matchCode = if matchLength == 0 then 0 else matchLength - MinMatch
    out(at) = ((math.min(literals, 15) << 4) | math.min(matchCode, 15)).toByte
    val afterToken =
      if literals >= 15 then putExtension(out, at + 1, literals - 15) else at + 1
    System.arraycopy(in, anchor, out, afterToken, literals)
    val afterLiterals = afterToken + literals
    if matchLength == 0 then afterLiterals
    else
      out(afterLiterals) = (offset & 0xff).toByte
      out(afterLiterals + 1) = (offset >>> 8).toByte
      if matchCode >= 15 then putExtension(out, afterLiterals + 2, matchCode - 15)
      else afterLiterals + 2

  /** A sequence length whose token nibble is `nibble`: the nibble itself, or while it is 15 the sum
    * with the bytes from `at` on, up to one below 255. Returns the length and the index after its
    * bytes, or a message naming `what` when the block ends first.
    */
  private def readLength(
      in: Array[Byte],
      nibble: Int,
      at: Int,
      what: String
  ): Either[String, (Long, Int)] =
    @annotation.tailrec
    def more(total: Long, i: Int): Either[String, (Long, Int)] =
      if i >= in.length then Left(s"lz4: $what cut off at input $i")
      else
        val b = in(i) & 0xff
        if b == 255 then more(total + 255, i + 1)
        else Right((total + b, i + 1))
    if nibble < 15 then Right((nibble.toLong, at)) else more(15L, at)

  /** The `lz4` envelope compression of protocol v4: the uncompressed length as a big-endian `[int]`
    * followed by one block. On decompression a length that is negative, above `maxLength`, or more
    * than 255 times the size of the block (more than LZ4 can expand to), fails before anything is
    * allocated.
    */
  val compressor: Compressor = new Compressor:
    val name: String = "lz4"

    def compress(bytes: ByteVector): Attempt[ByteVector] =
      Attempt.successful(ByteVector.fromInt(bytes.size.toInt) ++ Lz4.compress(bytes))

    def decompress(bytes: ByteVector, maxLength: Int): Attempt[ByteVector] =
      if bytes.size < 4 then
        Attempt.failure(Err(s"lz4: ${bytes.size} bytes, no room for the uncompressed length"))
      else
        val length = bytes.take(4L).toInt()
        val block  = bytes.drop(4L)
        if length < 0 then Attempt.failure(Err(s"lz4: negative uncompressed length $length"))
        else if length > maxLength then
          Attempt.failure(Err(s"lz4: uncompressed length $length exceeds the limit of $maxLength"))
        else if length.toLong > 255L * block.size then
          Attempt.failure(
            Err(s"lz4: $length bytes cannot come from ${block.size} bytes of block")
          )
        else Lz4.decompress(block, length)

  /** The `lz4` segment compression of protocol v5: one bare block, lengths in the segment header.
    */
  val segmentCompressor: SegmentCompressor = new SegmentCompressor:
    val name: String = "lz4"

    def compress(bytes: ByteVector): Attempt[ByteVector] = Attempt.successful(Lz4.compress(bytes))

    def decompress(bytes: ByteVector, uncompressedLength: Int): Attempt[ByteVector] =
      Lz4.decompress(bytes, uncompressedLength)
