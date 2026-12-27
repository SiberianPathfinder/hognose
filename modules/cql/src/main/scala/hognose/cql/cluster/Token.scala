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

package hognose.cql.cluster

import scodec.bits.{ByteOrdering, ByteVector}
import hognose.protocol.Value

/** A position on the ring of `Murmur3Partitioner`, the default partitioner since Cassandra 1.2. A
  * node owns the range from the previous token on the ring (exclusive) to each of its tokens
  * (inclusive).
  */
final case class Token(value: Long)

object Token:
  given Ordering[Token] = Ordering.by(_.value)

  private val c1 = 0x87c37b91114253d5L
  private val c2 = 0x4cf5ad432745937fL

  /** The two halves of Cassandra's murmur state. */
  private final case class Halves(h1: Long, h2: Long)

  /** One 16-byte block: its two little-endian longs `k1` and `k2`, unsigned. */
  private def mixBlock(h: Halves, k1: Long, k2: Long): Halves =
    val h1 = (java.lang.Long.rotateLeft(h.h1 ^ mixK1(k1), 27) + h.h2) * 5 + 0x52dce729L
    val h2 = (java.lang.Long.rotateLeft(h.h2 ^ mixK2(k2), 31) + h1) * 5 + 0x38495ab5L
    Halves(h1, h2)

  private def mixK1(k1: Long): Long = java.lang.Long.rotateLeft(k1 * c1, 31) * c2

  private def mixK2(k2: Long): Long = java.lang.Long.rotateLeft(k2 * c2, 33) * c1

  /** The bytes `from` until `from + count` of `key` as one long, each byte sign-extended and
    * shifted by its position, the way Cassandra's tail is read.
    */
  private def tailWord(key: ByteVector, from: Long, count: Int): Long =
    (0 until count).foldLeft(0L)((acc, i) => acc ^ (key.get(from + i).toLong << (8 * i)))

  /** The bytes after the last whole block: the last `rem` bytes of the key, `rem` below 16. */
  private def mixTail(h: Halves, key: ByteVector, offset: Long, rem: Int): Halves =
    val withK2 =
      if rem > 8 then h.copy(h2 = h.h2 ^ mixK2(tailWord(key, offset + 8, rem - 8)))
      else h
    if rem > 0 then withK2.copy(h1 = withK2.h1 ^ mixK1(tailWord(key, offset, math.min(rem, 8))))
    else withK2

  private def fmix(value: Long): Long =
    val a = (value ^ (value >>> 33)) * 0xff51afd7ed558ccdL
    val b = (a ^ (a >>> 33)) * 0xc4ceb9fe1a85ec53L
    b ^ (b >>> 33)

  /** The token Cassandra gives a partition key: `Murmur3Partitioner.getToken`.
    *
    * It is `h1`, the first half of Cassandra's own MurmurHash3 x64 128-bit hash of `key` with seed 0.
    * Cassandra's variant differs from the reference one in the tail (the last `length % 16` bytes):
    * it reads those bytes as '''signed''' (`(long) key.get(i)`, sign-extended) before shifting them
    * into `k1`/`k2`, while the 16-byte blocks are read as unsigned little-endian longs, as in the
    * reference. A hash of `Long.MinValue` becomes `Long.MaxValue`, because Cassandra reserves the
    * minimum token; an empty key has the minimum token, `Long.MinValue`.
    */
  def of(key: ByteVector): Token =
    if key.isEmpty then Token(Long.MinValue)
    else
      val blocks = key.size / 16
      val body   = (0L until blocks).foldLeft(Halves(0L, 0L)) { (h, i) =>
        val block = key.slice(i * 16, i * 16 + 16)
        mixBlock(
          h,
          block.take(8).toLong(signed = false, ordering = ByteOrdering.LittleEndian),
          block.drop(8).toLong(signed = false, ordering = ByteOrdering.LittleEndian)
        )
      }
      val tailed = mixTail(body, key, blocks * 16, (key.size % 16).toInt)
      val length = key.size
      val a      = tailed.h1 ^ length
      val b      = tailed.h2 ^ length
      val c      = a + b
      val d      = b + c
      val h1     = fmix(c) + fmix(d)
      Token(if h1 == Long.MinValue then Long.MaxValue else h1)

  /** An entry of the `tokens` column of `system.local` / `system.peers`: a decimal `Long`. `None`
    * when the text is not one, e.g. a token of another partitioner.
    */
  def parse(text: String): Option[Token] = text.toLongOption.map(Token(_))

/** The routing key of a statement: the serialized partition key the server computes the token of.
  */
private[cql] object RoutingKey:

  /** The routing key of a prepared statement's encoded `values`, from the partition key indices of
    * its PREPARED metadata:
    *   - one index: the bytes of that value;
    *   - several: for each index in order, `[short length][bytes][0x00]` (Cassandra's
    *     `CompositeType` encoding).
    *
    * `None` when there are no indices, an index is out of range, a partition key value is
    * `Value.Null` or `Value.Unset`, or a component of a composite key is longer than 65535 bytes.
    */
  def of(partitionKeyIndices: List[Int], values: List[Value]): Option[ByteVector] =
    partitionKeyIndices match
      case Nil         => None
      case List(index) => component(values, index)
      case indices     =>
        val parts = indices.flatMap(index => component(values, index))
        if parts.size != indices.size || parts.exists(_.size > 65535) then None
        else
          Some(parts.foldLeft(ByteVector.empty) { (acc, part) =>
            acc ++ ByteVector.fromInt(part.size.toInt, 2) ++ part ++ ByteVector(0: Byte)
          })

  /** The bytes of the partition key value at `index`; `None` when out of range or not present. */
  private def component(values: List[Value], index: Int): Option[ByteVector] =
    values.lift(index).flatMap {
      case Value.Present(bytes)     => Some(bytes)
      case Value.Null | Value.Unset => None
    }
