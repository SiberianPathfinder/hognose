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

import com.comcast.ip4s.*
import scodec.bits.*
import hognose.protocol.CodecAssertions

import java.time.{Instant, LocalDate, LocalTime}
import java.util.UUID

/** Byte-exact value vectors from native_protocol_v4.spec §6 and Cassandra's `VIntCoding` /
  * `DurationSerializer`. Do not edit to make an implementation pass: if a vector here disagrees
  * with the code, the code is wrong.
  */
class CqlCodecsGoldenSuite extends munit.FunSuite with CodecAssertions:
  import CqlCodecs as C

  test("ascii is 7-bit only"):
    assertGolden(C.ascii, "abc", "616263")
    assertGolden(C.ascii, "", "")
    assertEncodeFails(C.ascii, "é")
    assertDecodeFails(C.ascii, "80")

  test("text is UTF-8"):
    assertGolden(C.text, "é", "c3a9")
    assertDecodeFails(C.text, "ff")

  test("blob is raw"):
    assertGolden(C.blob, hex"cafe", "cafe")
    assertGolden(C.blob, ByteVector.empty, "")

  test("boolean: any non-zero byte is true"):
    assertGolden(C.boolean, true, "01")
    assertGolden(C.boolean, false, "00")
    assertDecodes(C.boolean, "02", true)
    assertDecodeFails(C.boolean, "0101")

  test("fixed-size integers"):
    assertGolden(C.tinyint, (-1).toByte, "ff")
    assertGolden(C.smallint, (-2).toShort, "fffe")
    assertGolden(C.int, 1, "00000001")
    assertGolden(C.bigint, -1L, "ffffffffffffffff")
    assertGolden(C.counter, 42L, "000000000000002a")

  test("fixed-size values must use exactly their size"):
    assertDecodeFails(C.int, "")
    assertDecodeFails(C.int, "000001")
    assertDecodeFails(C.int, "0000000100")
    assertDecodeFails(C.bigint, "00000001")

  test("every codec rejects bytes left over after the value"):
    assertDecodeFails(C.boolean, "01 00")
    assertDecodeFails(C.smallint, "0001 00")
    assertDecodeFails(C.float, "3f800000 00")
    assertDecodeFails(C.uuid, "0011223344554677 8899aabbccddeeff 00")
    assertDecodeFails(C.timestamp, "0000000000000000 00")
    assertDecodeFails(C.date, "80000000 00")
    assertDecodeFails(C.time, "0000000000000000 00")
    assertDecodeFails(C.duration, "02 04 06 00")
    assertDecodeFails(C.list(C.int), "00000001 00000004 00000001 00")
    assertDecodeFails(C.set(C.int), "00000000 00")
    assertDecodeFails(C.map(C.int, C.int), "00000000 00")

  test("floating point"):
    assertGolden(C.float, 1.0f, "3f800000")
    assertGolden(C.double, 1.0, "3ff0000000000000")

  test("varint: the spec's examples"):
    assertGolden(C.varint, BigInt(0), "00")
    assertGolden(C.varint, BigInt(127), "7f")
    assertGolden(C.varint, BigInt(128), "0080")
    assertGolden(C.varint, BigInt(-1), "ff")
    assertGolden(C.varint, BigInt(-128), "80")
    assertGolden(C.varint, BigInt(-129), "ff7f")
    assertDecodeFails(C.varint, "")

  test("decimal: [int] scale then varint unscaled"):
    assertGolden(C.decimal, BigDecimal("1.5"), "00000001 0f")
    assertGolden(C.decimal, BigDecimal("-0.01"), "00000002 ff")
    assertGolden(C.decimal, BigDecimal("1E+3"), "fffffffd 01")

  test("uuid and timeuuid"):
    val v4 = UUID.fromString("00112233-4455-4677-8899-aabbccddeeff")
    val v1 = UUID.fromString("c8b6a7a0-1d2e-11ee-be56-0242ac120002")
    assertGolden(C.uuid, v4, "0011223344554677 8899aabbccddeeff")
    assertGolden(C.timeuuid, v1, "c8b6a7a01d2e11ee be560242ac120002")
    assertEncodeFails(C.timeuuid, v4)
    assertDecodeFails(C.timeuuid, "0011223344554677 8899aabbccddeeff")

  test("inet has no port"):
    assertGolden(C.inet, ip"127.0.0.1", "7f000001")
    assertGolden(C.inet, ip"::1", "00000000000000000000000000000001")
    assertDecodeFails(C.inet, "7f00000100")

  test("timestamp is epoch milliseconds"):
    assertGolden(C.timestamp, Instant.EPOCH, "0000000000000000")
    assertGolden(C.timestamp, Instant.parse("2026-10-12T00:00:00Z"), "000001a12d68b800")
    assertEncodes(C.timestamp, Instant.parse("1970-01-01T00:00:00.000999Z"), "0000000000000000")

  test("date is unsigned days centred at 2^31"):
    assertGolden(C.date, LocalDate.of(1970, 1, 1), "80000000")
    assertGolden(C.date, LocalDate.of(1969, 12, 31), "7fffffff")
    assertGolden(C.date, LocalDate.of(2026, 10, 12), "80005102")
    assertEncodeFails(C.date, LocalDate.MAX)

  test("time is nanoseconds since midnight"):
    assertGolden(C.time, LocalTime.MIDNIGHT, "0000000000000000")
    assertGolden(C.time, LocalTime.of(12, 34, 56, 789_000_000), "000029327b048f40")
    assertGolden(C.time, LocalTime.MAX, "00004e94914effff")
    assertDecodeFails(C.time, "00004e94914f0000")
    assertDecodeFails(C.time, "ffffffffffffffff")

  test("duration: zigzag vints for months, days, nanoseconds"):
    assertGolden(C.duration, CqlDuration(1, 2, 3L), "02 04 06")
    assertGolden(C.duration, CqlDuration(-1, 0, -1L), "01 00 01")
    assertGolden(C.duration, CqlDuration(0, 0, 64L), "00 00 8080")
    assertGolden(C.duration, CqlDuration(0, 0, 3_600_000_000_000L), "00 00 fc068c61714000")
    assertGolden(C.duration, CqlDuration(Int.MaxValue, 0, 0L), "f0fffffffe 00 00")
    assertGolden(C.duration, CqlDuration(0, 0, Long.MinValue), "00 00 ffffffffffffffffff")

  test("duration: mixed signs are rejected"):
    assertEncodeFails(C.duration, CqlDuration(1, -1, 0L))
    assertDecodeFails(C.duration, "02 01 00")

  test("list, set, map: [int] count of [bytes] elements"):
    assertGolden(C.list(C.int), List(1, 2), "00000002 00000004 00000001 00000004 00000002")
    assertGolden(C.list(C.int), Nil, "00000000")
    assertGolden(C.set(C.text), Set("a"), "00000001 00000001 61")
    assertGolden(C.map(C.text, C.int), Map("a" -> 1), "00000001 00000001 61 00000004 00000001")

  test("nested collections carry the inner value as [bytes]"):
    assertGolden(
      C.list(C.list(C.int)),
      List(List(1)),
      "00000001 0000000c 00000001 00000004 00000001"
    )

  test("collections reject null elements and short input"):
    assertDecodeFails(C.list(C.int), "00000001 ffffffff")
    assertDecodeFails(C.map(C.text, C.int), "00000001 00000001 61 ffffffff")
    assertDecodeFails(C.list(C.int), "00000002 00000004 00000001")
    assertDecodeFails(C.list(C.int), "00000001 00000003 000001")

  test("tuple/udt components may be null"):
    assertGolden(C.components, List(Some(hex"01"), None), "00000001 01 ffffffff")
    assertGolden(C.components, Nil, "")

  // ---- vector (Cassandra 5.0 VectorType serializers) ---------------------------------------

  test("vector of a fixed-size element: elements back to back, no count, no lengths"):
    val floats = C.vector(C.float, 3, Some(4))
    assertGolden(floats, scala.List(1.0f, 2.0f, 3.0f), "3f800000 40000000 40400000")
    assertEncodeFails(floats, scala.List(1.0f))
    assertDecodeFails(floats, "3f800000 40000000")
    assertDecodeFails(floats, "3f800000 40000000 40400000 00")

  test("vector of a variable-size element: each element has an unsigned vint length"):
    val texts = C.vector(C.text, 2, None)
    assertGolden(texts, scala.List("a", "bc"), "01 61 02 6263")
    assertGolden(texts, scala.List("", "a"), "00 01 61")
    assertGolden(
      C.vector(C.text, 1, None),
      scala.List("a" * 200),
      "80c8" + "61" * 200
    )
    assertEncodeFails(texts, scala.List("a"))
    assertDecodeFails(texts, "01 61")
    assertDecodeFails(texts, "01 61 02 62")
    assertDecodeFails(texts, "01 61 02 6263 00")

  test("vector elements must be consumed entirely and have the announced fixed size"):
    assertEncodeFails(C.vector(C.text, 1, Some(4)), scala.List("abc"))
    assertDecodeFails(C.vector(C.int, 1, None), "02 0001")

  test("vectors have a positive dimension"):
    assertEncodeFails(C.vector(C.float, 0, Some(4)), Nil)
    assertDecodeFails(C.vector(C.float, 0, Some(4)), "")
