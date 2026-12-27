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

package hognose.cql

import cats.syntax.all.*
import munit.ScalaCheckSuite
import org.scalacheck.{Arbitrary, Gen}
import org.scalacheck.Prop.forAll
import scodec.bits.ByteVector
import hognose.cql.codec.all.*
import hognose.protocol.{Generators, Value}
import hognose.protocol.types.{CqlCodecs, CqlDuration}

import java.time.{Instant, LocalDate, LocalTime}
import java.util.UUID

/** Encode then decode gives back the value, for every base codec and for the combinators built from
  * them. Only valid inputs are generated.
  */
class CodecPropertySuite extends ScalaCheckSuite:

  /** The cells a row would carry for `values`, or None when a value is unset (never decodable). */
  private def cellsOf(values: List[Value]): Option[List[Option[ByteVector]]] =
    values.traverse {
      case Value.Present(bytes) => Some(Some(bytes))
      case Value.Null           => Some(None)
      case Value.Unset          => None
    }

  /** `decode(0, cellsOf(encode(a))) == Right(a)`, and the same with `decodeAt` from inside a wider
    * row.
    */
  private def roundtrips[A](codec: Codec[A], a: A): Boolean =
    codec.encode(a).toOption.flatMap(cellsOf).exists { cells =>
      val row = (None +: cells.toVector) :+ Some(ByteVector(0xff))
      codec.decode(0, cells) == Right(a) && codec.decodeAt(row, 1) == Right(a)
    }

  private def roundtrip[A](name: String, gen: Gen[A])(codec: Codec[A]): Unit =
    property(name)(forAll(gen)(a => roundtrips(codec, a)))

  /** Finite floats only: NaN is not equal to itself. */
  private val finiteFloat: Gen[Float]   = Arbitrary.arbFloat.arbitrary.suchThat(!_.isNaN)
  private val finiteDouble: Gen[Double] = Arbitrary.arbDouble.arbitrary.suchThat(!_.isNaN)

  /** Text of ASCII characters 0 to 127. */
  private val asciiText: Gen[String] =
    Gen.listOf(Gen.choose(0, 0x7f)).map(codes => codes.map(_.toChar).mkString)

  /** `timeuuid` values: version nibble 1 and the IETF variant. */
  private val timeBasedUuid: Gen[UUID] =
    Gen.zip(Arbitrary.arbLong.arbitrary, Arbitrary.arbLong.arbitrary).map { (msb, lsb) =>
      new UUID((msb & ~0xf000L) | 0x1000L, (lsb & 0x3fffffffffffffffL) | 0x8000000000000000L)
    }

  /** Decimal values from a scale and an unscaled integer, as the codec reads them. */
  private val decimalValue: Gen[BigDecimal] =
    Gen.zip(Gen.choose(-1000, 1000), Arbitrary.arbBigInt.arbitrary).map { (scale, unscaled) =>
      BigDecimal(new java.math.BigDecimal(unscaled.bigInteger, scale))
    }

  /** Durations whose three components share one sign. */
  private val durationValue: Gen[CqlDuration] =
    for
      negative <- Arbitrary.arbBool.arbitrary
      months   <- Gen.choose(0, Int.MaxValue)
      days     <- Gen.choose(0, Int.MaxValue)
      nanos    <- Gen.choose(0L, Long.MaxValue)
    yield
      val sign = if negative then -1 else 1
      CqlDuration(sign * months, sign * days, sign.toLong * nanos)

  /** Dates whose day count fits the unsigned 32-bit encoding around the 2^31 epoch offset. */
  private val dateValue: Gen[LocalDate] =
    Gen.choose(-(1L << 31), (1L << 31) - 1).map(days => LocalDate.ofEpochDay(days))

  /** Instants from any Long number of milliseconds. */
  private val timestampValue: Gen[Instant] =
    Arbitrary.arbLong.arbitrary.map(millis => Instant.ofEpochMilli(millis))

  /** Times of day in nanoseconds, from midnight to 23:59:59.999999999. */
  private val timeValue: Gen[LocalTime] =
    Gen.choose(0L, 86399999999999L).map(nanos => LocalTime.ofNanoOfDay(nanos))

  private val inetValue: Gen[com.comcast.ip4s.IpAddress] =
    Gen.oneOf(Generators.ipv4, Generators.ipv6)

  // Base codecs: one roundtrip per CQL type.

  roundtrip("ascii", asciiText)(ascii)
  roundtrip("text", Generators.utf8String)(text)
  roundtrip("varchar", Generators.utf8String)(varchar)
  roundtrip("blob", Generators.byteVector)(blob)
  roundtrip("boolean", Arbitrary.arbBool.arbitrary)(boolean)
  roundtrip("tinyint", Arbitrary.arbByte.arbitrary)(tinyint)
  roundtrip("smallint", Arbitrary.arbShort.arbitrary)(smallint)
  roundtrip("int", Arbitrary.arbInt.arbitrary)(int)
  roundtrip("bigint", Arbitrary.arbLong.arbitrary)(bigint)
  roundtrip("counter", Arbitrary.arbLong.arbitrary)(counter)
  roundtrip("float", finiteFloat)(float)
  roundtrip("double", finiteDouble)(double)
  roundtrip("varint", Arbitrary.arbBigInt.arbitrary)(varint)
  roundtrip("decimal", decimalValue)(decimal)
  roundtrip("uuid", Generators.uuid)(uuid)
  roundtrip("timeuuid", timeBasedUuid)(timeuuid)
  roundtrip("inet", inetValue)(inet)
  roundtrip("timestamp", timestampValue)(timestamp)
  roundtrip("date", dateValue)(date)
  roundtrip("time", timeValue)(time)
  roundtrip("duration", durationValue)(duration)

  // Collections.

  roundtrip("list of bigint", Gen.listOf(Arbitrary.arbLong.arbitrary))(list(bigint))
  roundtrip("set of text", Gen.listOf(Generators.utf8String).map(_.toSet))(set(text))
  roundtrip(
    "map of text to int",
    Gen.listOf(Gen.zip(Generators.utf8String, Arbitrary.arbInt.arbitrary)).map(_.toMap)
  )(map(text, int))

  property("vector of float roundtrips at any dimension"):
    forAll(Gen.choose(1, 8).flatMap(n => Gen.listOfN(n, finiteFloat).map(xs => (n, xs)))) {
      case (dimension, values) => roundtrips(vector(float, dimension), values)
    }

  property("vector of text roundtrips at any dimension"):
    forAll(
      Gen.choose(1, 8).flatMap(n => Gen.listOfN(n, Generators.utf8String).map(xs => (n, xs)))
    ) { case (dimension, values) =>
      roundtrips(vector(text, dimension), values)
    }

  roundtrip(
    "tuple of int, nullable text and a list",
    Gen.zip(
      Arbitrary.arbInt.arbitrary,
      Gen.option(Generators.utf8String),
      Gen.listOf(Arbitrary.arbLong.arbitrary)
    )
  )(tuple(int *: text.opt *: list(bigint)))

  // Null and unset handling.

  roundtrip("optional int", Gen.option(Arbitrary.arbInt.arbitrary))(int.opt)

  roundtrip(
    "settable int without unset",
    Gen.option(Arbitrary.arbInt.arbitrary).map(Settable.fromOption)
  )(int.settable)

  // User-defined types.

  final case class Address(street: String, zip: Option[Int])

  private val address: ValueCodec[Address] =
    udt("shop", "address")(field("street", text) *: field("zip", int.opt)).to[Address]

  private val addressValue: Gen[Address] =
    Gen.zip(Generators.utf8String, Gen.option(Arbitrary.arbInt.arbitrary)).map { (street, zip) =>
      Address(street, zip)
    }

  roundtrip("udt with a nullable field", addressValue)(address)
  roundtrip("list of udt", Gen.listOf(addressValue))(list(address))

  /** The one cell of a UDT value with `extras` appended as [bytes] components. */
  private def withTrailingComponents(
      cell: Option[ByteVector],
      extras: List[ByteVector]
  ): Option[List[Option[ByteVector]]] =
    cell.flatMap { bytes =>
      CqlCodecs.components
        .decode(bytes.bits)
        .toOption
        .flatMap { result =>
          CqlCodecs.components.encode(result.value ++ extras.map(Some(_))).toOption
        }
        .map(bits => List(Some(bits.bytes)))
    }

  property("a udt value with trailing components it does not know decodes unchanged"):
    forAll(addressValue, Gen.listOf(Generators.byteVector)) { (value, extras) =>
      address
        .encode(value)
        .toOption
        .flatMap(cellsOf)
        .flatMap {
          case List(cell) => withTrailingComponents(cell, extras)
          case _          => None
        }
        .exists(cells => address.decode(0, cells) == Right(value))
    }

  // Products.

  roundtrip(
    "three columns",
    Gen.zip(Arbitrary.arbInt.arbitrary, Generators.utf8String, Arbitrary.arbBool.arbitrary)
  )(int *: text *: boolean)

  // Fast decoding: the codecs that read common cells directly agree with their scodec codecs on
  // any bytes, well-formed or not, error messages included.

  /** Bytes of any length up to 20, often of a fixed type's size, sometimes not UTF-8. */
  private val anyCell: Gen[ByteVector] =
    Gen
      .oneOf(
        Gen.choose(0, 20).flatMap(n => Gen.listOfN(n, Arbitrary.arbByte.arbitrary)),
        Gen.oneOf(1, 2, 4, 8, 16).flatMap(n => Gen.listOfN(n, Arbitrary.arbByte.arbitrary)),
        Generators.utf8String.map(_.getBytes("UTF-8").toList),
        Gen.listOf(Gen.oneOf(0x80, 0xc3, 0xe2, 0xff, 0x61).map(_.toByte))
      )
      .map(ByteVector(_))

  /** A collection of up to 6 cells, some null, of the wrong size or repeated; its count may be off
    * and its bytes cut short or followed by others.
    */
  private val anyCollection: Gen[ByteVector] =
    val short = Gen.oneOf(ByteVector(0, 1), ByteVector(0, 2), ByteVector(1), ByteVector.empty)
    val cell  = Gen.frequency(
      12 -> short.map(bytes => ByteVector.fromInt(bytes.size.toInt) ++ bytes),
      1  -> Gen.oneOf(-1, -2, Int.MinValue, Int.MaxValue).map(ByteVector.fromInt(_)),
      1  -> anyCell
    )
    val valid = Gen.oneOf(ByteVector(0, 1), ByteVector(0, 2), ByteVector(3, 4))
    for
      cells <- Gen.oneOf(
        Gen.choose(0, 6).flatMap(Gen.listOfN(_, cell)),
        Gen.choose(0, 6).flatMap(Gen.listOfN(_, valid.map(ByteVector.fromInt(2) ++ _)))
      )
      count <- Gen.frequency(
        6 -> Gen.const(cells.size),
        3 -> Gen.const(cells.size / 2),
        1 -> Gen.oneOf(-1, cells.size + 1, Int.MaxValue)
      )
      bytes = cells.foldLeft(ByteVector.fromInt(count))(_ ++ _)
      cut  <- Gen.frequency(4 -> Gen.const(0L), 1 -> Gen.choose(0L, bytes.size))
      tail <- Gen.frequency(4 -> Gen.const(ByteVector.empty), 1 -> anyCell)
    yield bytes.dropRight(cut) ++ tail

  private def agreesWithScodec[A](
      name: String,
      codec: ValueCodec[A],
      reference: scodec.Codec[A],
      cells: Gen[ByteVector] = anyCell
  ): Unit =
    property(s"$name decodes like its scodec codec"):
      val scodecOnly = ValueCodec(codec.dataType, reference)
      forAll(cells) { bytes =>
        // toString: NaN floats are not equal to themselves
        codec.decodeValue(Some(bytes)).map(_.toString) ==
          scodecOnly.decodeValue(Some(bytes)).map(_.toString)
      }

  agreesWithScodec("text", text, CqlCodecs.text)
  agreesWithScodec("blob", blob, CqlCodecs.blob)
  agreesWithScodec("boolean", boolean, CqlCodecs.boolean)
  agreesWithScodec("tinyint", tinyint, CqlCodecs.tinyint)
  agreesWithScodec("smallint", smallint, CqlCodecs.smallint)
  agreesWithScodec("int", int, CqlCodecs.int)
  agreesWithScodec("bigint", bigint, CqlCodecs.bigint)
  agreesWithScodec("counter", counter, CqlCodecs.counter)
  agreesWithScodec("float", float, CqlCodecs.float)
  agreesWithScodec("double", double, CqlCodecs.double)
  agreesWithScodec("uuid", uuid, CqlCodecs.uuid)
  agreesWithScodec("timeuuid", timeuuid, CqlCodecs.timeuuid)
  agreesWithScodec("timestamp", timestamp, CqlCodecs.timestamp)

  private def element(role: String) = asElement(smallint, role)
  agreesWithScodec(
    "list",
    list(smallint),
    CqlCodecs.list(element("list element")),
    anyCollection
  )
  agreesWithScodec("set", set(smallint), CqlCodecs.set(element("set element")), anyCollection)
  agreesWithScodec(
    "map",
    map(smallint, smallint),
    CqlCodecs.map(element("map key"), element("map value")),
    anyCollection
  )

  /** Collections of `n` elements of 16 bytes, now and then of another size: uuids of any version.
    */
  private def uuidCells(perElement: Int): Gen[ByteVector] =
    val uuidCell = Gen.zip(Gen.oneOf(1, 1, 1, 4), Gen.long, Gen.long).map { (version, high, low) =>
      ByteVector.fromLong((high & ~0xf000L) | (version.toLong << 12)) ++ ByteVector.fromLong(low)
    }
    val cell = Gen.frequency(30 -> uuidCell, 1 -> uuidCell.map(_.drop(1)))
    for
      count <- Gen.choose(0, 4)
      cells <- Gen.listOfN(count * perElement, cell)
    yield cells.foldLeft(ByteVector.fromInt(count))((all, c) =>
      all ++ ByteVector.fromInt(c.size.toInt) ++ c
    )

  agreesWithScodec(
    "list of timeuuid",
    list(timeuuid),
    CqlCodecs.list(asElement(timeuuid, "list element")),
    uuidCells(1)
  )
  agreesWithScodec(
    "map of uuid to timeuuid",
    map(uuid, timeuuid),
    CqlCodecs.map(asElement(uuid, "map key"), asElement(timeuuid, "map value")),
    uuidCells(2)
  )
  agreesWithScodec(
    "list of text",
    list(text),
    CqlCodecs.list(asElement(text, "list element")),
    anyCollection
  )
