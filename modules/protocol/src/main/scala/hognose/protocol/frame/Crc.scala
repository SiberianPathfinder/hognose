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

import scodec.bits.ByteVector

import java.util.zip.CRC32
import scala.annotation.tailrec

/** The checksums of v5 segments, computed exactly as Cassandra does
  * (`org.apache.cassandra.net.Crc`). CRC32 is `java.util.zip`'s, which the JVM runs on the CPU's
  * own instructions.
  */
object Crc:

  /** CRC24 with initial value 0x875060 and polynomial 0x1974F0B over the low `bytes` bytes of
    * `value`, least significant byte first (Cassandra's `Crc.crc24(long, int)`). The result is in
    * the low 24 bits. `bytes` is 3 for an uncompressed segment header and 5 for a compressed one.
    */
  def crc24(value: Long, bytes: Int): Int =
    @tailrec
    def bit(acc: Int, left: Int): Int =
      if left == 0 then acc
      else
        val shifted = acc << 1
        bit(if (shifted & 0x1000000) != 0 then shifted ^ CrcPoly24 else shifted, left - 1)
    @tailrec
    def byte(crc: Int, index: Int): Int =
      if index >= bytes then crc
      else byte(bit(crc ^ (((value >>> (8 * index)) & 0xff).toInt << 16), 8), index + 1)
    byte(CrcInit24, 0)

  /** CRC32 (the IEEE polynomial, as `java.util.zip.CRC32`) of the four bytes `FA 2D 55 CA` followed
    * by `bytes`, as Cassandra's `Crc.crc32()` seeds it. Returned as the signed `Int` of the 32-bit
    * value.
    */
  def crc32(bytes: ByteVector): Int =
    val crc = new CRC32
    crc.update(Seed32)
    // the buffers are read-only, so CRC32 copies them through a block of 4 KB: still far cheaper
    // than a table
    bytes.foldLeftBB(())((_, buffer) => crc.update(buffer))
    crc.getValue.toInt

  private val CrcInit24: Int = 0x875060
  private val CrcPoly24: Int = 0x1974f0b

  /** The bytes `Crc.crc32()` feeds before the payload. */
  private val Seed32: Array[Byte] = Array(0xfa, 0x2d, 0x55, 0xca).map(_.toByte)
