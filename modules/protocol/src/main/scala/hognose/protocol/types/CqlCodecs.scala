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

package hognose.protocol.types

import com.comcast.ip4s.IpAddress
import scodec.{Attempt, Codec, DecodeResult, Err, SizeBound}
import scodec.bits.{BitVector, ByteVector}
import scodec.codecs as C
import hognose.protocol.notation.Notation

import java.time.{Instant, LocalDate, LocalTime}
import java.util.UUID

/** Codecs for the contents of a single CQL value (spec §6), i.e. the bytes inside a `[bytes]` or
  * `[value]` cell, without its length prefix.
  *
  * Every codec decodes one complete value: it is given exactly the bytes of the cell and must
  * consume all of them. Too few or too many bytes are a decoding error. A zero-length cell is
  * therefore an error for fixed-size types; mapping it to "empty" is left to higher layers. Null
  * cells never reach these codecs.
  */
object CqlCodecs:

  /** Offset of the Unix epoch in the `date` encoding: 1970-01-01 is 2^31^. */
  private val DateEpochOffset: Long = 1L << 31

  /** Largest nanosecond-of-day value: 23:59:59.999999999. */
  private val MaxNanoOfDay: Long = 86399999999999L

  /** US-ASCII text. Any byte above 0x7f fails on decode; any non-ASCII character fails on encode.
    */
  val ascii: Codec[String] = C.bytes.exmap[String](
    bytes =>
      if bytes.toArray.exists(_ < 0) then
        Attempt.failure(Err("ascii value contains a byte above 0x7f"))
      else
        bytes.decodeAscii.fold(
          _ => Attempt.failure(Err("ascii value is not valid US-ASCII")),
          text => Attempt.successful(text)
        )
    ,
    text =>
      if text.exists(_ > 0x7f) then
        Attempt.failure(Err(s"ascii text contains a non-ASCII character in $text"))
      else Attempt.successful(ByteVector(text.toArray.map(_.toByte)))
  )

  /** UTF-8 text (`text`/`varchar`). Malformed UTF-8 fails on decode. */
  val text: Codec[String] = C.utf8.complete

  /** Raw bytes, any length. */
  val blob: Codec[ByteVector] = C.bytes

  /** One byte: 0 is false, any other value is true. Encodes true as 0x01. */
  val boolean: Codec[Boolean] =
    C.int8.xmap[Boolean](_ != 0, flag => if flag then 1 else 0).complete

  /** 1-byte two's complement. */
  val tinyint: Codec[Byte] = C.int8.xmap[Byte](_.toByte, _.toInt).complete

  /** 2-byte two's complement. */
  val smallint: Codec[Short] = C.int16.xmap[Short](_.toShort, _.toInt).complete

  /** 4-byte two's complement. */
  val int: Codec[Int] = C.int32.complete

  /** 8-byte two's complement. */
  val bigint: Codec[Long] = C.int64.complete

  /** Same encoding as [[bigint]]. */
  val counter: Codec[Long] = bigint

  /** IEEE 754 binary32. */
  val float: Codec[Float] = C.float.complete

  /** IEEE 754 binary64. */
  val double: Codec[Double] = C.double.complete

  /** Arbitrary-precision integer in minimal big-endian two's complement: 0 is `00`, 128 is `0080`,
    * -129 is `ff7f`. Zero bytes is a decoding error.
    */
  val varint: Codec[BigInt] = C.bytes.exmap[BigInt](
    bytes =>
      if bytes.isEmpty then Attempt.failure(Err("varint must have at least one byte"))
      else Attempt.successful(BigInt(bytes.toArray)),
    n => Attempt.successful(ByteVector(n.toByteArray))
  )

  /** An `[int]` scale followed by a [[varint]] unscaled value: value = unscaled × 10^-scale^. */
  val decimal: Codec[BigDecimal] = Notation.int
    .flatZip(_ => varint)
    .exmap[BigDecimal](
      // Unlimited precision: the default Scala context would round unscaled values past 34 digits.
      { case (scale, unscaled) =>
        Attempt.successful(BigDecimal.exact(new java.math.BigDecimal(unscaled.bigInteger, scale)))
      },
      bd => Attempt.successful((bd.scale, BigInt(bd.bigDecimal.unscaledValue)))
    )

  /** 16 bytes, any UUID version. */
  val uuid: Codec[UUID] = Notation.uuid.complete

  /** 16 bytes, must be a version 1 (time-based) UUID on encode and decode. */
  val timeuuid: Codec[UUID] = uuid.exmap[UUID](requireTimeBased, requireTimeBased)

  /** 4 bytes (IPv4) or 16 bytes (IPv6), no port. */
  val inet: Codec[IpAddress] = C.bytes.exmap[IpAddress](
    bytes =>
      if bytes.size != 4 && bytes.size != 16 then
        Attempt.failure(Err(s"inet value must be 4 or 16 bytes, got ${bytes.size}"))
      else
        Attempt.fromOption(
          IpAddress.fromBytes(bytes.toArray),
          Err(s"inet value of ${bytes.size} bytes is not a valid address")
        )
    ,
    ip => Attempt.successful(ByteVector(ip.toBytes))
  )

  /** Milliseconds since the Unix epoch as a signed 8-byte integer. Encoding drops sub-millisecond
    * precision and fails for instants whose millisecond count does not fit a Long.
    */
  val timestamp: Codec[Instant] = C.int64
    .exmap[Instant](
      millis => Attempt.successful(Instant.ofEpochMilli(millis)),
      instant =>
        if instant.isBefore(Instant.ofEpochMilli(Long.MinValue)) || !instant.isBefore(
            Instant.ofEpochMilli(Long.MaxValue).plusMillis(1)
          )
        then
          Attempt.failure(Err(s"timestamp $instant is outside the range of a Long of milliseconds"))
        else Attempt.successful(instant.toEpochMilli)
    )
    .complete

  /** Days as an unsigned 4-byte integer with the Unix epoch at 2^31^ (so 1970-01-01 is `80000000`).
    * Dates outside that range fail on encode.
    */
  val date: Codec[LocalDate] = C.uint32
    .exmap[LocalDate](
      days => Attempt.successful(LocalDate.ofEpochDay(days - DateEpochOffset)),
      date =>
        val shifted = date.toEpochDay + DateEpochOffset
        if shifted < 0 || shifted > 0xffffffffL then
          Attempt.failure(Err(s"date $date is outside the range of an unsigned 32-bit day count"))
        else Attempt.successful(shifted)
    )
    .complete

  /** Nanoseconds since midnight as a signed 8-byte integer, 0 to 86399999999999. Values outside
    * that range fail on decode.
    */
  val time: Codec[LocalTime] = C.int64
    .exmap[LocalTime](
      nanos =>
        if nanos < 0 || nanos > MaxNanoOfDay then
          Attempt.failure(Err(s"time of $nanos nanoseconds is outside 0..$MaxNanoOfDay"))
        else Attempt.successful(LocalTime.ofNanoOfDay(nanos)),
      t => Attempt.successful(t.toNanoOfDay)
    )
    .complete

  /** Three signed vints (months, days, nanoseconds), each zigzag-encoded and then written as
    * Cassandra's unsigned vint: the count of leading 1-bits in the first byte is the number of
    * extra bytes that follow (0 to 8), the remaining bits of the first byte are the high bits of
    * the value. Mixed-sign components fail on encode and decode.
    */
  val duration: Codec[CqlDuration] = zigzagVint
    .flatZip(_ => zigzagVint)
    .flatZip(_ => zigzagVint)
    .exmap[CqlDuration](
      { case ((months, days), nanos) => checkedDuration(months, days, nanos) },
      duration => checkedComponents(duration)
    )
    .complete

  /** `[int]` n followed by n elements, each a `[bytes]` holding one element value. A null element
    * is a decoding error: Cassandra collections cannot contain nulls.
    */
  def list[A](element: Codec[A]): Codec[List[A]] =
    C.listOfN(collectionCount, cell(element)).complete

  /** Same layout as [[list]]. Duplicate elements on the wire collapse into one. */
  def set[A](element: Codec[A]): Codec[Set[A]] =
    list(element).xmap[Set[A]](_.toSet, _.toList)

  /** `[int]` n followed by n key/value pairs, each a `[bytes]`. Null keys or values are a decoding
    * error.
    */
  def map[K, V](key: Codec[K], value: Codec[V]): Codec[Map[K, V]] =
    mapEntries(key, value).xmap[Map[K, V]](_.toMap, _.toList)

  /** The layout of [[map]], as key/value pairs in the order they are written: duplicate keys are
    * kept. Null keys or values are a decoding error.
    */
  def mapEntries[K, V](key: Codec[K], value: Codec[V]): Codec[List[(K, V)]] =
    C.listOfN(collectionCount, cell(key).flatZip(_ => cell(value))).complete

  /** `vector<element, dimension>` (Cassandra 5.0): exactly `dimension` non-null elements, without a
    * count.
    *   - `elementSize = Some(n)` (see [[DataType.valueLengthIfFixed]]): the elements are written
    *     back to back, `n` bytes each, so the value is exactly `n × dimension` bytes. Encoding an
    *     element to any other size fails.
    *   - `elementSize = None`: each element is prefixed with its length as an unsigned vint (the
    *     same vint as in [[duration]], not zigzagged).
    *
    * Each element must be consumed entirely by `element`. A wrong element count fails on encode and
    * decode; so does a dimension ≤ 0.
    */
  def vector[A](element: Codec[A], dimension: Int, elementSize: Option[Int]): Codec[List[A]] =
    if dimension <= 0 then C.fail[List[A]](Err(s"vector dimension $dimension must be positive"))
    else
      val slot: Codec[A] = elementSize match
        case Some(size) => fixedSizeElement(element, size)
        case None       => prefixedElement(element)
      C.listOfN(C.provide(dimension), slot)
        .exmap[List[A]](
          values => Attempt.successful(values),
          values =>
            if values.size != dimension then
              Attempt.failure(Err(s"vector needs $dimension elements, got ${values.size}"))
            else Attempt.successful(values)
        )
        .complete

  /** One element of exactly `size` bytes, consumed entirely by `element`. */
  private def fixedSizeElement[A](element: Codec[A], size: Int): Codec[A] =
    val bits  = size.toLong * 8
    val whole = element.complete
    new Codec[A]:
      def sizeBound: SizeBound = SizeBound.exact(bits)

      def encode(a: A): Attempt[BitVector] =
        whole.encode(a).flatMap { encoded =>
          if encoded.size == bits then Attempt.successful(encoded)
          else
            Attempt.failure(
              Err(s"vector element encodes to ${encoded.size / 8} bytes, expected $size")
            )
        }

      def decode(input: BitVector): Attempt[DecodeResult[A]] =
        C.bits(bits).decode(input).flatMap { case DecodeResult(payload, rest) =>
          whole.decodeValue(payload).map(a => DecodeResult(a, rest))
        }

  /** One element preceded by its length as an unsigned vint, consumed entirely by `element`. */
  private def prefixedElement[A](element: Codec[A]): Codec[A] =
    val whole = element.complete
    new Codec[A]:
      def sizeBound: SizeBound = SizeBound.atLeast(8L)

      def encode(a: A): Attempt[BitVector] =
        for
          payload <- element.encode(a).flatMap(toBytes)
          prefix  <- unsignedVint.encode(payload.size.toLong)
        yield prefix ++ payload.bits

      def decode(input: BitVector): Attempt[DecodeResult[A]] =
        unsignedVint.decode(input).flatMap { case DecodeResult(length, afterLength) =>
          val available = afterLength.size / 8
          if length < 0 || length > scala.Int.MaxValue || length > available then
            Attempt.failure(
              Err(s"vector element length $length does not fit the $available bytes that remain")
            )
          else
            C.bits(length * 8).decode(afterLength).flatMap { case DecodeResult(payload, rest) =>
              whole.decodeValue(payload).map(a => DecodeResult(a, rest))
            }
        }

  /** Tuple and UDT values: a sequence of `[bytes]` components, until the input ends. Components may
    * be null. A UDT value may carry fewer components than its type has fields; matching components
    * to field types is left to higher layers.
    */
  val components: Codec[List[Option[ByteVector]]] = C.list(Notation.bytes)

  /** Codec for a collection element count: a non-negative `[int]`. */
  private def collectionCount: Codec[Int] = Notation.int.exmap[Int](
    count =>
      if count < 0 then Attempt.failure(Err(s"collection count $count is negative"))
      else Attempt.successful(count),
    count => Attempt.successful(count)
  )

  /** One `[bytes]` cell holding a value decoded with `element`. Null cells are rejected, and the
    * cell's bytes must be consumed entirely by `element`.
    */
  private def cell[A](element: Codec[A]): Codec[A] =
    val whole = element.complete
    Notation.bytes.exmap[A](
      {
        case None        => Attempt.failure(Err("collection element is null"))
        case Some(bytes) => whole.decodeValue(bytes.bits)
      },
      a => whole.encode(a).flatMap(toBytes).map(bytes => Some(bytes))
    )

  /** Converts bits that must form whole bytes into a [[ByteVector]]. */
  private def toBytes(bits: BitVector): Attempt[ByteVector] =
    if bits.size % 8 == 0 then Attempt.successful(bits.bytes)
    else Attempt.failure(Err(s"encoded value is ${bits.size} bits, not a whole number of bytes"))

  /** Fails when a UUID is not version 1. */
  private def requireTimeBased(uuid: UUID): Attempt[UUID] =
    if uuid.version() == 1 then Attempt.successful(uuid)
    else Attempt.failure(Err(s"timeuuid must be a version 1 UUID, got version ${uuid.version()}"))

  /** Cassandra's unsigned vint, see [[duration]]. Decoding reads the first byte, then exactly as
    * many extra bytes as its leading 1-bits announce. Encoding picks the shortest form.
    */
  private def unsignedVint: Codec[Long] = new Codec[Long]:
    def sizeBound: SizeBound = SizeBound.bounded(8L, 72L)

    def encode(value: Long): Attempt[BitVector] =
      // The first byte holds 7 - k value bits when k extra bytes follow, so k extra bytes hold
      // 7 + 7k bits; k = 8 takes the whole 64 bits after a 0xff prefix.
      val extra  = (0 until 8).find(k => (value >>> (7 + 7 * k)) == 0L).getOrElse(8)
      val prefix = (0xff00 >> extra) & 0xff
      val high   = if extra == 8 then 0 else (value >>> (8 * extra)).toInt
      val low    = ByteVector.fromLong(value).takeRight(extra.toLong)
      Attempt.successful((ByteVector((prefix | high).toByte) ++ low).bits)

    def decode(bits: BitVector): Attempt[DecodeResult[Long]] =
      C.uint8.decode(bits).flatMap { case DecodeResult(first, afterFirst) =>
        val extra = Integer.numberOfLeadingZeros(~first & 0xff) - 24
        C.bytes(extra).decode(afterFirst).map { case DecodeResult(payload, remainder) =>
          val high = (first & (0xff >>> (extra + 1))).toLong
          DecodeResult(payload.foldLeft(high)((acc, b) => (acc << 8) | (b & 0xff)), remainder)
        }
      }

  /** Unsigned vint carrying a zigzag-encoded signed value. */
  private def zigzagVint: Codec[Long] = unsignedVint.xmap[Long](unzigzag, zigzag)

  private def zigzag(n: Long): Long = (n << 1) ^ (n >> 63)

  private def unzigzag(u: Long): Long = (u >>> 1) ^ -(u & 1L)

  private def fitsInt(n: Long): Boolean = n.toInt.toLong == n

  /** True when all values are non-negative or all are non-positive. Zero counts as both. */
  private def sameSign(values: Long*): Boolean =
    values.forall(_ >= 0) || values.forall(_ <= 0)

  private def checkedDuration(months: Long, days: Long, nanos: Long): Attempt[CqlDuration] =
    if !fitsInt(months) then Attempt.failure(Err(s"duration months $months does not fit an Int"))
    else if !fitsInt(days) then Attempt.failure(Err(s"duration days $days does not fit an Int"))
    else if !sameSign(months, days, nanos) then
      Attempt.failure(
        Err(
          s"duration components must share one sign, got months $months, days $days, nanoseconds $nanos"
        )
      )
    else Attempt.successful(CqlDuration(months.toInt, days.toInt, nanos))

  private def checkedComponents(duration: CqlDuration): Attempt[((Long, Long), Long)] =
    val months = duration.months.toLong
    val days   = duration.days.toLong
    val nanos  = duration.nanoseconds
    if !sameSign(months, days, nanos) then
      Attempt.failure(
        Err(
          s"duration components must share one sign, got months $months, days $days, nanoseconds $nanos"
        )
      )
    else Attempt.successful(((months, days), nanos))
