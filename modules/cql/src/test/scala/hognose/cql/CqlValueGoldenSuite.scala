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

import com.comcast.ip4s.*
import scodec.bits.*
import hognose.cql.CqlValue as V
import hognose.protocol.Value
import hognose.protocol.types.{CqlDuration, DataType}

import java.time.{Instant, LocalDate, LocalTime}
import java.util.UUID

/** How [[CqlValue]] reads and writes cells of every type, and the CQL literals it writes. The bytes
  * follow native_protocol_v4.spec §6. Do not edit to make an implementation pass: if a vector here
  * disagrees with the code, the code is wrong.
  */
class CqlValueGoldenSuite extends munit.FunSuite:

  private def bytes(hex: String): ByteVector = ByteVector.fromValidHex(hex)

  private def decodes(dataType: DataType, hex: String, expected: CqlValue)(using
      munit.Location
  ): Unit =
    assertEquals(CqlValue.decode(dataType, bytes(hex)), expected)
    assertEquals(CqlValue.codec(dataType).encodeValue(expected), Right(Value.Present(bytes(hex))))

  private val uuid     = UUID.fromString("7e01c3a2-5b7d-4e0b-9f3a-2c1d0e9f8a7b")
  private val timeuuid = UUID.fromString("5bd0c3a0-ac6e-11f1-8f3a-2c1d0e9f8a7b")

  test("every scalar type decodes into the case of its shape and encodes back"):
    decodes(DataType.Ascii, "6162", V.Text("ab"))
    decodes(DataType.Varchar, "c3a9", V.Text("é"))
    decodes(DataType.Blob, "cafe", V.Blob(hex"cafe"))
    decodes(DataType.Boolean, "01", V.Boolean(true))
    decodes(DataType.Tinyint, "ff", V.Tinyint(-1))
    decodes(DataType.Smallint, "0100", V.Smallint(256))
    decodes(DataType.Int, "0000002a", V.Int(42))
    decodes(DataType.Bigint, "ffffffffffffffff", V.Bigint(-1L))
    decodes(DataType.Counter, "0000000000000007", V.Bigint(7L))
    decodes(DataType.Varint, "0080", V.Varint(BigInt(128)))
    decodes(DataType.Float, "3fc00000", V.Float(1.5f))
    decodes(DataType.Double, "3ff8000000000000", V.Double(1.5))
    decodes(DataType.Decimal, "00000002" + "04d2", V.Decimal(BigDecimal("12.34")))
    decodes(DataType.Uuid, "7e01c3a25b7d4e0b9f3a2c1d0e9f8a7b", V.Uuid(uuid))
    decodes(DataType.Timeuuid, "5bd0c3a0ac6e11f18f3a2c1d0e9f8a7b", V.Timeuuid(timeuuid))
    decodes(DataType.Inet, "0a000001", V.Inet(ip"10.0.0.1"))
    decodes(DataType.Timestamp, "0000000000000001", V.Timestamp(Instant.ofEpochMilli(1)))
    decodes(DataType.Date, "80000001", V.Date(LocalDate.of(1970, 1, 2)))
    decodes(DataType.Time, "0000000000000001", V.Time(LocalTime.ofNanoOfDay(1)))
    decodes(DataType.Duration, "020406", V.Duration(CqlDuration(1, 2, 3)))

  test("an empty text cell is the empty string"):
    assertEquals(CqlValue.decode(DataType.Varchar, ByteVector.empty), V.Text(""))

  test("a list keeps its elements in order"):
    decodes(
      DataType.List(DataType.Int),
      "00000002" + "00000004" + "00000002" + "00000004" + "00000001",
      V.List(List(V.Int(2), V.Int(1)))
    )

  test("a set keeps the order the server wrote"):
    decodes(
      DataType.Set(DataType.Varchar),
      "00000002" + "00000001" + "62" + "00000001" + "61",
      V.Set(List(V.Text("b"), V.Text("a")))
    )

  test("a map keeps its entries in the order the server wrote"):
    decodes(
      DataType.Map(DataType.Varchar, DataType.Int),
      "00000002" + "00000001" + "62" + "00000004" + "00000001" + "00000001" + "61" +
        "00000004" + "00000002",
      V.Map(List(V.Text("b") -> V.Int(1), V.Text("a") -> V.Int(2)))
    )

  test("collections nest"):
    decodes(
      DataType.List(DataType.Map(DataType.Int, DataType.Set(DataType.Int))),
      "00000001" + "0000001c" + "00000001" + "00000004" + "00000007" + "0000000c" + "00000001" +
        "00000004" + "00000009",
      V.List(List(V.Map(List(V.Int(7) -> V.Set(List(V.Int(9)))))))
    )

  test("a tuple has one nullable component per type"):
    decodes(
      DataType.Tuple(List(DataType.Int, DataType.Varchar)),
      "00000004" + "00000001" + "ffffffff",
      V.Tuple(List(Some(V.Int(1)), None))
    )

  test("a tuple with another number of components is Raw"):
    val tpe  = DataType.Tuple(List(DataType.Int, DataType.Varchar))
    val cell = bytes("00000004" + "00000001")
    assert(
      CqlValue.decode(tpe, cell) match
        case V.Raw(`tpe`, `cell`, Some(_)) => true
        case _                             => false
    )

  private val address = DataType.Udt(
    "shop",
    "address",
    List("street" -> DataType.Varchar, "zip" -> DataType.Int, "Floor" -> DataType.Int)
  )

  test("a UDT names its fields; fields missing at the end of the value are null"):
    assertEquals(
      CqlValue.decode(address, bytes("00000001" + "61" + "00000004" + "00000005")),
      V.Udt(List("street" -> Some(V.Text("a")), "zip" -> Some(V.Int(5)), "Floor" -> None))
    )

  test("UDT fields encode in the type's order, whatever order they are given in"):
    assertEquals(
      CqlValue
        .codec(address)
        .encodeValue(V.Udt(List("zip" -> Some(V.Int(5)), "street" -> Some(V.Text("a"))))),
      Right(Value.Present(bytes("00000001" + "61" + "00000004" + "00000005" + "ffffffff")))
    )

  test("a UDT field the type does not have fails to encode"):
    assert(CqlValue.codec(address).encodeValue(V.Udt(List("city" -> None))).isLeft)

  test("a vector of a fixed-size type has no length prefixes"):
    decodes(
      DataType.Vector(DataType.Float, 2),
      "3f800000" + "40000000",
      V.Vector(List(V.Float(1f), V.Float(2f)))
    )

  test("a vector of a variable-size type prefixes each element with a vint"):
    decodes(
      DataType.Vector(DataType.Varchar, 2),
      "01" + "61" + "02" + "6263",
      V.Vector(List(V.Text("a"), V.Text("bc")))
    )

  test("a custom type is Raw without an error, and encodes its bytes"):
    val tpe = DataType.Custom("org.example.Point")
    decodes(tpe, "0102", V.Raw(tpe, hex"0102", None))

  test("a cell that does not decode is Raw with the error"):
    assert(
      CqlValue.decode(DataType.Int, hex"0001") match
        case V.Raw(DataType.Int, b, Some(_)) => b == hex"0001"
        case _                               => false
    )

  test("a Raw value encodes its bytes for its own type only"):
    val raw = V.Raw(DataType.Int, hex"0001", Some("bad"))
    assertEquals(CqlValue.codec(DataType.Int).encodeValue(raw), Right(Value.Present(hex"0001")))
    assert(CqlValue.codec(DataType.Bigint).encodeValue(raw).isLeft)

  test("a value of another shape fails to encode"):
    assert(CqlValue.codec(DataType.Int).encodeValue(V.Text("1")).isLeft)
    assert(CqlValue.codec(DataType.List(DataType.Int)).encodeValue(V.Set(Nil)).isLeft)
    assert(CqlValue.codec(DataType.Int).encodeValue(V.Bigint(1L)).isLeft)

  test("null is rejected unless the codec is opt"):
    assert(CqlValue.codec(DataType.Int).decodeValue(None).isLeft)
    assertEquals(CqlValue.codec(DataType.Int).opt.decodeValue(None), Right(None))
    assertEquals(CqlValue.codec(DataType.Int).opt.encodeValue(None), Right(Value.Null))

  test("the codec has the type it was built for"):
    val types = List(
      DataType.Int,
      DataType.Counter,
      DataType.Map(DataType.Varchar, DataType.List(DataType.Int)),
      address,
      DataType.Tuple(List(DataType.Int)),
      DataType.Vector(DataType.Float, 3),
      DataType.Custom("x")
    )
    types.foreach(tpe => assertEquals(CqlValue.codec(tpe).dataType, tpe))

  test("literals of scalars"):
    assertEquals(V.Text("it's").toCql, "'it''s'")
    assertEquals(V.Boolean(false).toCql, "false")
    assertEquals(V.Tinyint(-1).toCql, "-1")
    assertEquals(V.Int(42).toCql, "42")
    assertEquals(V.Bigint(Long.MinValue).toCql, "-9223372036854775808")
    assertEquals(
      V.Varint(BigInt("123456789012345678901234567890")).toCql,
      "123456789012345678901234567890"
    )
    assertEquals(V.Float(1.5f).toCql, "1.5")
    assertEquals(V.Double(Double.NaN).toCql, "NaN")
    assertEquals(V.Double(Double.NegativeInfinity).toCql, "-Infinity")
    assertEquals(V.Double(1e10).toCql, "1.0E10")
    assertEquals(V.Decimal(BigDecimal("1E+3")).toCql, "1000")
    assertEquals(V.Decimal(BigDecimal("-0.010")).toCql, "-0.010")
    assertEquals(V.Uuid(uuid).toCql, "7e01c3a2-5b7d-4e0b-9f3a-2c1d0e9f8a7b")
    assertEquals(V.Timeuuid(timeuuid).toCql, "5bd0c3a0-ac6e-11f1-8f3a-2c1d0e9f8a7b")
    assertEquals(V.Blob(hex"cafe").toCql, "0xcafe")
    assertEquals(V.Blob(ByteVector.empty).toCql, "0x")
    assertEquals(V.Inet(ip"10.0.0.1").toCql, "'10.0.0.1'")

  test("literals of dates and times"):
    assertEquals(
      V.Timestamp(Instant.parse("2026-10-17T21:04:11.482Z")).toCql,
      "'2026-10-17 21:04:11.482+0000'"
    )
    assertEquals(V.Timestamp(Instant.ofEpochMilli(Long.MaxValue)).toCql, "9223372036854775807")
    // year 0 is 1 BC: the proleptic year, not the year of the era (which would print 0001)
    assertEquals(
      V.Timestamp(Instant.parse("0000-06-01T00:00:00Z")).toCql,
      "'0000-06-01 00:00:00.000+0000'"
    )
    assertEquals(V.Date(LocalDate.of(2026, 10, 17)).toCql, "'2026-10-17'")
    assertEquals(V.Date(LocalDate.ofEpochDay(-(1L << 31))).toCql, "0")
    assertEquals(V.Time(LocalTime.of(21, 4, 11, 482000000)).toCql, "'21:04:11.482000000'")

  test("literals of durations"):
    assertEquals(V.Duration(CqlDuration(1, 2, 3)).toCql, "1mo2d3ns")
    assertEquals(V.Duration(CqlDuration(0, 0, 0)).toCql, "0ns")
    assertEquals(V.Duration(CqlDuration(0, -2, -3)).toCql, "-2d3ns")
    assertEquals(V.Duration(CqlDuration(0, 0, Long.MinValue)).toCql, "-9223372036854775808ns")

  test("literals of collections, tuples, UDTs and vectors"):
    assertEquals(V.List(List(V.Int(1), V.Int(2))).toCql, "[1, 2]")
    assertEquals(V.Set(List(V.Text("a"))).toCql, "{'a'}")
    assertEquals(V.Set(Nil).toCql, "{}")
    assertEquals(V.Map(List(V.Text("k") -> V.List(Nil))).toCql, "{'k': []}")
    assertEquals(V.Tuple(List(Some(V.Int(1)), None)).toCql, "(1, null)")
    assertEquals(
      V.Udt(List("street" -> Some(V.Text("a")), "Floor" -> None, "say \"hi\"" -> None)).toCql,
      "{street: 'a', \"Floor\": null, \"say \"\"hi\"\"\": null}"
    )
    assertEquals(V.Vector(List(V.Float(1f), V.Float(2f))).toCql, "[1.0, 2.0]")
    assertEquals(V.Raw(DataType.Custom("x"), hex"0102", None).toCql, "0x0102")
