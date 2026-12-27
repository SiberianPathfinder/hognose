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

import hognose.protocol.CodecAssertions
import hognose.protocol.ProtocolVersion.{V4, V5}

/** Byte-exact `[option]` vectors from native_protocol_v4.spec and v5.spec §4.2.5.2, and marshal
  * class names as Cassandra 5.0 writes them (`AbstractType.toString`, `TypeParser.stringify*`). Do
  * not edit to make an implementation pass: if a vector here disagrees with the code, the code is
  * wrong.
  */
class DataTypeGoldenSuite extends munit.FunSuite with CodecAssertions:
  import DataType.*

  test("simple types are a bare [short] id"):
    assertGolden(codec(V4), Int, "0009")
    assertGolden(codec(V4), Varchar, "000d")
    assertGolden(codec(V4), Timestamp, "000b")
    assertGolden(codec(V4), Tinyint, "0014")

  test("text is varchar on the wire"):
    assertEquals(Text, Varchar)

  test("duration arrives as a custom type in v4"):
    assertGolden(
      codec(V4),
      Duration,
      "0000 002c 6f72672e6170616368652e63617373616e6472612e64622e6d61727368616c2e4475726174696f6e54797065"
    )

  test("collections"):
    assertGolden(codec(V4), List(Int), "0020 0009")
    assertGolden(codec(V4), Set(Uuid), "0022 000c")
    assertGolden(codec(V4), Map(Varchar, List(Int)), "0021 000d 0020 0009")

  test("udt: keyspace, name, then (field name, type) pairs"):
    assertGolden(
      codec(V4),
      Udt("ks", "addr", scala.List("street" -> Varchar, "zip" -> Int)),
      "0030 0002 6b73 0004 61646472 0002 0006 737472656574 000d 0003 7a6970 0009"
    )

  test("tuple"):
    assertGolden(codec(V4), Tuple(scala.List(Int, Varchar)), "0031 0002 0009 000d")

  test("ids outside v4 are rejected: 0x000a (old text) and 0x0015 (v5 duration)"):
    assertDecodeFails(codec(V4), "000a")
    assertDecodeFails(codec(V4), "0015")

  test("nesting is limited to MaxDepth"):
    assertDecodes(
      codec(V4),
      "0020" * MaxDepth + "0009",
      (1 to MaxDepth).foldLeft(Int: DataType)((t, _) => List(t))
    )
    assertDecodeFails(codec(V4), "0020" * (MaxDepth + 1) + "0009")

  // ---- v5, duration and vector -------------------------------------------------------------

  private val vectorFloat3 =
    "0000 0059 6f72672e6170616368652e63617373616e6472612e64622e6d61727368616c2e566563746f7254797065286f72672e6170616368652e63617373616e6472612e64622e6d61727368616c2e466c6f617454797065202c203329"

  test("v5: duration has its own id 0x0015; ids outside v5 are rejected"):
    assertGolden(codec(V5), Duration, "0015")
    assertGolden(codec(V5), List(Duration), "0020 0015")
    assertGolden(codec(V5), Int, "0009")
    assertDecodeFails(codec(V5), "000a")
    assertDecodeFails(codec(V5), "0016")

  test("v5: the v4 custom form of duration still decodes to Duration"):
    assertDecodes(
      codec(V5),
      "0000 002c 6f72672e6170616368652e63617373616e6472612e64622e6d61727368616c2e4475726174696f6e54797065",
      Duration
    )

  test("vector travels as a custom type in both versions, with Cassandra's ' , ' separator"):
    assertGolden(codec(V4), Vector(Float, 3), vectorFloat3)
    assertGolden(codec(V5), Vector(Float, 3), vectorFloat3)

  test("vector class names are parsed leniently: short names, no blanks"):
    assertDecodes(
      codec(V5),
      "0000 0017 566563746f725479706528466c6f6174547970652c3329",
      Vector(Float, 3)
    )

  test("other custom names stay Custom, even when they parse to another type"):
    assertGolden(codec(V5), Custom("com.example.Foo"), "0000 000f 636f6d2e6578616d706c652e466f6f")
    assertGolden(
      codec(V4),
      Custom("org.apache.cassandra.db.marshal.ListType(org.apache.cassandra.db.marshal.Int32Type)"),
      "0000 0053 6f72672e6170616368652e63617373616e6472612e64622e6d61727368616c2e4c69737454797065286f72672e6170616368652e63617373616e6472612e64622e6d61727368616c2e496e7433325479706529"
    )
    // a non-positive dimension is not a vector
    assertGolden(
      codec(V5),
      Custom("VectorType(FloatType , 0)"),
      "0000 0019 566563746f725479706528466c6f617454797065202c203029"
    )

  test("Custom names that have their own case, and empty vectors, fail to encode"):
    for version <- scala.List(V4, V5) do
      assertEncodeFails(codec(version), Custom(DurationClass))
      assertEncodeFails(codec(version), Custom("VectorType(FloatType , 3)"))
      assertEncodeFails(codec(version), Vector(Float, 0))

  // ---- marshal class names -----------------------------------------------------------------

  private val M = "org.apache.cassandra.db.marshal."

  test("fromClassName: every simple type, fully qualified and short"):
    val simple = scala.List(
      "AsciiType"         -> Ascii,
      "LongType"          -> Bigint,
      "BytesType"         -> Blob,
      "BooleanType"       -> Boolean,
      "CounterColumnType" -> Counter,
      "DecimalType"       -> Decimal,
      "DoubleType"        -> Double,
      "FloatType"         -> Float,
      "Int32Type"         -> Int,
      "TimestampType"     -> Timestamp,
      "UUIDType"          -> Uuid,
      "UTF8Type"          -> Varchar,
      "IntegerType"       -> Varint,
      "TimeUUIDType"      -> Timeuuid,
      "InetAddressType"   -> Inet,
      "SimpleDateType"    -> Date,
      "TimeType"          -> Time,
      "ShortType"         -> Smallint,
      "ByteType"          -> Tinyint,
      "DurationType"      -> Duration
    )
    for (name, tpe) <- simple do
      assertEquals(fromClassName(M + name), Some(tpe), name)
      assertEquals(fromClassName(name), Some(tpe), name)
      assertEquals(className(tpe), M + name)

  test("fromClassName: collections, tuples, frozen and reversed wrappers"):
    assertEquals(
      fromClassName(
        s"${M}MapType(${M}UTF8Type,${M}FrozenType(${M}ListType(${M}Int32Type)))"
      ),
      Some(Map(Varchar, List(Int)))
    )
    assertEquals(fromClassName(s"${M}SetType(${M}ReversedType(${M}UUIDType))"), Some(Set(Uuid)))
    assertEquals(
      fromClassName(s"${M}TupleType(${M}Int32Type,${M}UTF8Type)"),
      Some(Tuple(scala.List(Int, Varchar)))
    )
    assertEquals(fromClassName("ListType( Int32Type )"), Some(List(Int)))

  test("fromClassName: user types have hex-encoded type and field names"):
    val udt  = Udt("ks", "addr", scala.List("street" -> Varchar, "zip" -> Int))
    val name = s"${M}UserType(ks,61646472,737472656574:${M}UTF8Type,7a6970:${M}Int32Type)"
    assertEquals(fromClassName(name), Some(udt))
    assertEquals(className(udt), name)

  test("fromClassName: vectors, nested vectors, and unknown element classes"):
    assertEquals(fromClassName(s"${M}VectorType(${M}FloatType , 3)"), Some(Vector(Float, 3)))
    assertEquals(
      fromClassName(s"${M}VectorType(${M}VectorType(${M}FloatType , 2) , 3)"),
      Some(Vector(Vector(Float, 2), 3))
    )
    assertEquals(
      fromClassName("VectorType(com.example.Foo , 2)"),
      Some(Vector(Custom("com.example.Foo"), 2))
    )

  test("fromClassName: unknown or malformed names give None"):
    for name <- scala.List(
        "com.example.Foo",
        "",
        "VectorType(FloatType , 0)",
        "VectorType(FloatType , -1)",
        "VectorType(FloatType)",
        "VectorType(FloatType , x)",
        "ListType(Int32Type",
        "ListType(Int32Type,UTF8Type)",
        "ListType()",
        "MapType(UTF8Type)",
        "Int32Type(UTF8Type)",
        "UserType(ks,zz,7a6970:Int32Type)",
        "UserType(ks,61646472,7a6970)",
        "ListType(Int32Type) trailing"
      )
    do assertEquals(fromClassName(name), None, name)

  test("fromClassName: nesting is limited to MaxDepth"):
    val ok = (1 to MaxDepth).foldLeft("Int32Type")((t, _) => s"ListType($t)")
    assertEquals(
      fromClassName(ok),
      Some((1 to MaxDepth).foldLeft(Int: DataType)((t, _) => List(t)))
    )
    assertEquals(fromClassName(s"ListType($ok)"), None)

  test("className: vectors use ' , ' before the dimension; Custom is kept verbatim"):
    assertEquals(className(Vector(Float, 3)), s"${M}VectorType(${M}FloatType , 3)")
    assertEquals(
      className(Map(Varchar, List(Int))),
      s"${M}MapType(${M}UTF8Type,${M}ListType(${M}Int32Type))"
    )
    assertEquals(
      className(Tuple(scala.List(Int, Duration))),
      s"${M}TupleType(${M}Int32Type,${M}DurationType)"
    )
    assertEquals(className(Custom("com.example.Foo")), "com.example.Foo")

  test("valueLengthIfFixed follows Cassandra's valueLengthIfFixed"):
    val fixed = scala.List(
      Boolean                   -> 1,
      Int                       -> 4,
      Float                     -> 4,
      Bigint                    -> 8,
      Double                    -> 8,
      Timestamp                 -> 8,
      Uuid                      -> 16,
      Timeuuid                  -> 16,
      Vector(Float, 3)          -> 12,
      Vector(Vector(Int, 2), 3) -> 24
    )
    for (tpe, size) <- fixed do assertEquals(valueLengthIfFixed(tpe), Some(size), tpe.toString)
    for tpe <- scala.List(
        Smallint,
        Tinyint,
        Date,
        Time,
        Counter,
        Varchar,
        Blob,
        Duration,
        List(Int),
        Tuple(scala.List(Int)),
        Vector(Varchar, 2),
        Custom("com.example.Foo")
      )
    do assertEquals(valueLengthIfFixed(tpe), None, tpe.toString)

  test("cqlName writes types as CQL does, freezing nested collections, tuples and UDTs"):
    val address = Udt("shop", "address", scala.List("street" -> Varchar))
    for (tpe, expected) <- scala.List(
        Int                                       -> "int",
        Varchar                                   -> "text",
        Ascii                                     -> "ascii",
        Bigint                                    -> "bigint",
        Counter                                   -> "counter",
        Timeuuid                                  -> "timeuuid",
        Duration                                  -> "duration",
        Tinyint                                   -> "tinyint",
        List(Int)                                 -> "list<int>",
        Set(Varchar)                              -> "set<text>",
        Map(Varchar, Bigint)                      -> "map<text, bigint>",
        Tuple(scala.List(Int, Varchar))           -> "tuple<int, text>",
        Vector(Float, 3)                          -> "vector<float, 3>",
        address                                   -> "shop.address",
        List(List(Int))                           -> "list<frozen<list<int>>>",
        Map(Varchar, Tuple(scala.List(Int, Int))) -> "map<text, frozen<tuple<int, int>>>",
        Set(address)                              -> "set<frozen<shop.address>>",
        Tuple(
          scala.List(Map(Int, Int), address)
        )                         -> "tuple<frozen<map<int, int>>, frozen<shop.address>>",
        Vector(List(Float), 2)    -> "vector<frozen<list<float>>, 2>",
        Custom("com.example.Foo") -> "'com.example.Foo'"
      )
    do assertEquals(cqlName(tpe), expected, tpe.toString)
