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

import munit.ScalaCheckSuite
import org.scalacheck.{Arbitrary, Gen}
import org.scalacheck.Prop.forAll
import scodec.Codec
import hognose.protocol.Generators.*

import java.time.{Instant, LocalDate, LocalTime}
import java.util.UUID

/** Roundtrip and range properties for every CQL value codec (spec §6). */
class CqlCodecsPropertySuite extends ScalaCheckSuite:
  import CqlCodecs as C

  /** `decode(encode(a))` gives back `a` and consumes every bit. */
  private def roundtrips[A](codec: Codec[A])(a: A): Boolean =
    codec
      .encode(a)
      .flatMap(codec.decode)
      .toOption
      .exists(result => result.value == a && result.remainder.isEmpty)

  private def roundtripProperty[A](name: String, gen: Gen[A], codec: Codec[A]): Unit =
    property(s"$name roundtrips")(forAll(gen)(a => roundtrips(codec)(a)))

  /** Finite floats only: NaN is not equal to itself, so it cannot roundtrip under `==`. */
  private val finiteFloat: Gen[Float]   = Arbitrary.arbFloat.arbitrary.suchThat(!_.isNaN)
  private val finiteDouble: Gen[Double] = Arbitrary.arbDouble.arbitrary.suchThat(!_.isNaN)

  private val asciiString: Gen[String] =
    Gen.listOf(Gen.choose(0, 0x7f)).map(codes => codes.map(_.toChar).mkString)

  /** Random two's complement integers from one to 60 bytes, so up to 480 bits. */
  private val hugeBigInt: Gen[BigInt] =
    Gen
      .choose(1, 60)
      .flatMap(n => Gen.listOfN(n, Arbitrary.arbByte.arbitrary))
      .map(bytes => BigInt(bytes.toArray))

  private val uuidV1: Gen[UUID] =
    Gen.zip(Arbitrary.arbLong.arbitrary, Arbitrary.arbLong.arbitrary).map { (msb, lsb) =>
      new UUID((msb & ~0xf000L) | 0x1000L, (lsb & 0x3fffffffffffffffL) | 0x8000000000000000L)
    }

  /** Scale values: small, large and the Int extremes. */
  private val scale: Gen[Int] = Gen.frequency(
    4 -> Gen.choose(-1000, 1000),
    1 -> Gen.const(Int.MinValue),
    1 -> Gen.const(Int.MaxValue),
    4 -> Arbitrary.arbInt.arbitrary
  )

  private val decimal: Gen[BigDecimal] =
    Gen.zip(hugeBigInt, scale).map { (unscaled, scale) =>
      BigDecimal.exact(new java.math.BigDecimal(unscaled.bigInteger, scale))
    }

  /** Integers in `lo..hi`, with both bounds drawn more often. */
  private def bounded(lo: Int, hi: Int): Gen[Int] =
    Gen.frequency(1 -> Gen.const(lo), 1 -> Gen.const(hi), 8 -> Gen.choose(lo, hi))

  private def boundedLong(lo: Long, hi: Long): Gen[Long] =
    Gen.frequency(1 -> Gen.const(lo), 1 -> Gen.const(hi), 8 -> Gen.choose(lo, hi))

  /** Durations whose three components all share one sign, including the Int and Long extremes. */
  private val duration: Gen[CqlDuration] =
    Gen.oneOf(
      for
        months <- bounded(0, Int.MaxValue)
        days   <- bounded(0, Int.MaxValue)
        nanos  <- boundedLong(0L, Long.MaxValue)
      yield CqlDuration(months, days, nanos),
      for
        months <- bounded(Int.MinValue, 0)
        days   <- bounded(Int.MinValue, 0)
        nanos  <- boundedLong(Long.MinValue, 0L)
      yield CqlDuration(months, days, nanos)
    )

  /** Epoch days of every encodable date, both ends included. */
  private val encodableEpochDay: Gen[Long] = Gen.frequency(
    1 -> Gen.const(-(1L << 31)),
    1 -> Gen.const((1L << 31) - 1),
    8 -> Gen.choose(-(1L << 31), (1L << 31) - 1)
  )

  /** Millisecond timestamps across the whole Long range, with the extremes. */
  private val millis: Gen[Long] = Gen.frequency(
    1 -> Gen.const(Long.MinValue),
    1 -> Gen.const(Long.MaxValue),
    8 -> Gen.choose(Long.MinValue, Long.MaxValue)
  )

  roundtripProperty("ascii", asciiString, C.ascii)
  roundtripProperty("text", utf8String, C.text)
  roundtripProperty("blob", byteVector, C.blob)
  roundtripProperty("boolean", Arbitrary.arbBool.arbitrary, C.boolean)
  roundtripProperty("tinyint", Arbitrary.arbByte.arbitrary, C.tinyint)
  roundtripProperty("smallint", Arbitrary.arbShort.arbitrary, C.smallint)
  roundtripProperty("int", Arbitrary.arbInt.arbitrary, C.int)
  roundtripProperty("bigint", Arbitrary.arbLong.arbitrary, C.bigint)
  roundtripProperty("counter", Arbitrary.arbLong.arbitrary, C.counter)
  roundtripProperty("float", finiteFloat, C.float)
  roundtripProperty("double", finiteDouble, C.double)
  roundtripProperty("varint", hugeBigInt, C.varint)
  roundtripProperty("uuid", uuid, C.uuid)
  roundtripProperty("timeuuid", uuidV1, C.timeuuid)
  roundtripProperty("inet", Gen.oneOf(ipv4, ipv6), C.inet)
  roundtripProperty("timestamp", millis.map(Instant.ofEpochMilli), C.timestamp)
  roundtripProperty(
    "date",
    encodableEpochDay.map(day => LocalDate.ofEpochDay(day)),
    C.date
  )
  roundtripProperty(
    "time",
    Gen.choose(0L, 86399999999999L).map(LocalTime.ofNanoOfDay),
    C.time
  )
  roundtripProperty("duration", duration, C.duration)

  /** Vector dimensions from one to 32. */
  private val dimension: Gen[Int] = Gen.choose(1, 32)

  property("vector of float roundtrips, with fixed-size elements"):
    forAll(dimension.flatMap(n => Gen.listOfN(n, finiteFloat))) { values =>
      roundtrips(C.vector(C.float, values.size, DataType.valueLengthIfFixed(DataType.Float)))(
        values
      )
    }

  property("vector of text roundtrips, with length-prefixed elements"):
    forAll(dimension.flatMap(n => Gen.listOfN(n, utf8String))) { values =>
      roundtrips(C.vector(C.text, values.size, DataType.valueLengthIfFixed(DataType.Varchar)))(
        values
      )
    }

  roundtripProperty("list(int)", Gen.listOf(Arbitrary.arbInt.arbitrary), C.list(C.int))
  roundtripProperty("list(text)", Gen.listOf(utf8String), C.list(C.text))
  roundtripProperty(
    "list(list(int))",
    Gen.listOf(Gen.listOf(Arbitrary.arbInt.arbitrary)),
    C.list(C.list(C.int))
  )
  roundtripProperty(
    "set(int)",
    Gen.listOf(Arbitrary.arbInt.arbitrary).map(_.toSet),
    C.set(C.int)
  )
  roundtripProperty("set(text)", Gen.listOf(utf8String).map(_.toSet), C.set(C.text))
  roundtripProperty(
    "map(text, int)",
    Gen.mapOf(Gen.zip(utf8String, Arbitrary.arbInt.arbitrary)),
    C.map(C.text, C.int)
  )
  roundtripProperty(
    "map(int, list(int))",
    Gen.mapOf(Gen.zip(Arbitrary.arbInt.arbitrary, Gen.listOf(Arbitrary.arbInt.arbitrary))),
    C.map(C.int, C.list(C.int))
  )
  roundtripProperty(
    "components",
    Gen.listOf(Gen.option(byteVector)),
    C.components
  )

  property("decimal roundtrips with equal value and the same scale") {
    forAll(decimal) { bd =>
      C.decimal
        .encode(bd)
        .flatMap(C.decimal.decode)
        .toOption
        .exists(result => result.value == bd && result.value.scale == bd.scale)
    }
  }

  property("decimal roundtrips with trailing zeros kept") {
    forAll(Gen.zip(hugeBigInt, Gen.choose(-50, 50))) { (unscaled, scale) =>
      val bd = BigDecimal.exact(new java.math.BigDecimal(unscaled.bigInteger, scale))
      C.decimal
        .encode(bd)
        .flatMap(C.decimal.decode)
        .toOption
        .exists(_.value.scale == scale)
    }
  }

  property("date: epoch days outside the unsigned 32-bit range fail to encode") {
    // java.time's own bounds are LocalDate.MIN and LocalDate.MAX, see LocalDate.ofEpochDay.
    val beyondEncodable = Gen.oneOf(
      Gen.choose(LocalDate.MIN.toEpochDay, -(1L << 31) - 1),
      Gen.choose(1L << 31, LocalDate.MAX.toEpochDay)
    )
    forAll(beyondEncodable) { day =>
      C.date.encode(LocalDate.ofEpochDay(day)).isFailure
    }
  }

  property("timestamp: instants past the Long millisecond range fail to encode") {
    val tooLate  = Instant.ofEpochMilli(Long.MaxValue).plusMillis(1)
    val tooEarly = Instant.ofEpochMilli(Long.MinValue).minusMillis(1)
    assert(C.timestamp.encode(tooLate).isFailure)
    assert(C.timestamp.encode(tooEarly).isFailure)
    assert(C.timestamp.encode(Instant.ofEpochMilli(Long.MaxValue)).isSuccessful)
    assert(C.timestamp.encode(Instant.ofEpochMilli(Long.MinValue)).isSuccessful)
  }

  property("timestamp drops sub-millisecond precision") {
    forAll(millis) { ms =>
      val withNanos = Instant.ofEpochMilli(ms).plusNanos(999_999L)
      C.timestamp
        .encode(withNanos)
        .flatMap(C.timestamp.decode)
        .toOption
        .exists(_.value == Instant.ofEpochMilli(ms))
    }
  }

  /** Appending one byte to a valid encoding must fail decoding. Only codecs whose encoding fixes
    * its own size are checked: codecs that read to the end of their input (ascii, text, blob,
    * varint, decimal, components) legitimately decode a longer value from one extra byte, and inet
    * is checked for IPv4 only, since an IPv6 address plus one byte is also rejected by size.
    */
  private def rejectsTrailingByte[A](name: String, gen: Gen[A], codec: Codec[A]): Unit =
    property(s"$name rejects one trailing byte")(
      forAll(gen, Arbitrary.arbByte.arbitrary) { (a, extra) =>
        codec
          .encode(a)
          .toOption
          .exists(bits => codec.decode(bits ++ scodec.bits.ByteVector(extra).bits).isFailure)
      }
    )

  rejectsTrailingByte("boolean", Arbitrary.arbBool.arbitrary, C.boolean)
  rejectsTrailingByte("tinyint", Arbitrary.arbByte.arbitrary, C.tinyint)
  rejectsTrailingByte("smallint", Arbitrary.arbShort.arbitrary, C.smallint)
  rejectsTrailingByte("int", Arbitrary.arbInt.arbitrary, C.int)
  rejectsTrailingByte("bigint", Arbitrary.arbLong.arbitrary, C.bigint)
  rejectsTrailingByte("counter", Arbitrary.arbLong.arbitrary, C.counter)
  rejectsTrailingByte("float", finiteFloat, C.float)
  rejectsTrailingByte("double", finiteDouble, C.double)
  rejectsTrailingByte("uuid", uuid, C.uuid)
  rejectsTrailingByte("timeuuid", uuidV1, C.timeuuid)
  rejectsTrailingByte("inet (IPv4)", ipv4, C.inet)
  rejectsTrailingByte("timestamp", millis.map(Instant.ofEpochMilli), C.timestamp)
  rejectsTrailingByte(
    "date",
    encodableEpochDay.map(day => LocalDate.ofEpochDay(day)),
    C.date
  )
  rejectsTrailingByte("time", Gen.choose(0L, 86399999999999L).map(LocalTime.ofNanoOfDay), C.time)
  rejectsTrailingByte("duration", duration, C.duration)
  rejectsTrailingByte("list(int)", Gen.listOf(Arbitrary.arbInt.arbitrary), C.list(C.int))
  rejectsTrailingByte(
    "set(int)",
    Gen.listOf(Arbitrary.arbInt.arbitrary).map(_.toSet),
    C.set(C.int)
  )
  rejectsTrailingByte(
    "map(text, int)",
    Gen.mapOf(Gen.zip(utf8String, Arbitrary.arbInt.arbitrary)),
    C.map(C.text, C.int)
  )
