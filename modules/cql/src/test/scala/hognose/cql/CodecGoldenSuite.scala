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

import scodec.bits.*
import hognose.cql.codec.all.*
import hognose.protocol.Value
import hognose.protocol.types.{CqlDuration, DataType}

/** Bind values, cell layouts and error positions of the cql codecs. The bytes follow
  * native_protocol_v4.spec §6. Do not edit to make an implementation pass: if a vector here
  * disagrees with the code, the code is wrong.
  */
class CodecGoldenSuite extends munit.FunSuite:

  private def present(hex: String): Value           = Value.Present(ByteVector.fromValidHex(hex))
  private def cell(hex: String): Option[ByteVector] = Some(ByteVector.fromValidHex(hex))

  final case class Person(id: Int, name: String, active: Boolean)
  final case class Wrapper(value: Int)

  test("a value codec fills one marker of its type"):
    assertEquals(int.types, List(DataType.Int))
    assertEquals(int.length, 1)
    assertEquals(int.encode(42), Right(List(present("0000002a"))))
    assertEquals(int.decode(0, List(cell("0000002a"))), Right(42))

  test("every base codec has its CQL type"):
    val expected = List(
      ascii     -> DataType.Ascii,
      text      -> DataType.Varchar,
      varchar   -> DataType.Varchar,
      blob      -> DataType.Blob,
      boolean   -> DataType.Boolean,
      tinyint   -> DataType.Tinyint,
      smallint  -> DataType.Smallint,
      int       -> DataType.Int,
      bigint    -> DataType.Bigint,
      counter   -> DataType.Counter,
      float     -> DataType.Float,
      double    -> DataType.Double,
      varint    -> DataType.Varint,
      decimal   -> DataType.Decimal,
      uuid      -> DataType.Uuid,
      timeuuid  -> DataType.Timeuuid,
      inet      -> DataType.Inet,
      timestamp -> DataType.Timestamp,
      date      -> DataType.Date,
      time      -> DataType.Time,
      duration  -> DataType.Duration
    )
    expected.foreach((codec, dataType) => assertEquals(codec.dataType, dataType))

  test("base codecs write the value bytes of §6"):
    assertEquals(text.encode("é"), Right(List(present("c3a9"))))
    assertEquals(bigint.encode(-1L), Right(List(present("ffffffffffffffff"))))
    assertEquals(boolean.encode(true), Right(List(present("01"))))
    assertEquals(
      duration.encode(CqlDuration(1, 2, 3)),
      Right(List(present("020406")))
    )

  test("a null cell fails unless the codec is opt or settable"):
    assert(int.decode(3, List(None)).left.exists(e => e.offset == 3 && e.length == 1))
    assertEquals(int.opt.decode(0, List(None)), Right(None))
    assertEquals(int.opt.decode(0, List(cell("00000001"))), Right(Some(1)))
    assertEquals(int.opt.encode(None), Right(List(Value.Null)))
    assertEquals(int.opt.dataType, DataType.Int)

  test("settable binds present, null and unset"):
    assertEquals(int.settable.encode(Settable.Present(1)), Right(List(present("00000001"))))
    assertEquals(int.settable.encode(Settable.Null), Right(List(Value.Null)))
    assertEquals(int.settable.encode(Settable.Unset), Right(List(Value.Unset)))
    assertEquals(int.settable.decode(0, List(None)), Right(Settable.Null))
    assertEquals(int.settable.decode(0, List(cell("00000002"))), Right(Settable.Present(2)))

  test("a value codec decodes exactly one cell"):
    assert(int.decode(0, Nil).isLeft)
    assert(int.decode(0, List(cell("00000001"), cell("00000002"))).isLeft)

  test("malformed bytes fail with the cell's position"):
    assert(int.decode(5, List(cell("0001"))).left.exists(e => e.offset == 5 && e.length == 1))
    assert(ascii.encode("é").left.exists(_.offset == 0))

  test("*: concatenates markers and splits cells in order"):
    val codec = int *: text *: boolean
    assertEquals(codec.types, List(DataType.Int, DataType.Varchar, DataType.Boolean))
    assertEquals(
      codec.encode((1, "a", true)),
      Right(List(present("00000001"), present("61"), present("01")))
    )
    assertEquals(
      codec.decode(0, List(cell("00000001"), cell("61"), cell("01"))),
      Right((1, "a", true))
    )

  test("errors of later components are shifted by the earlier components' length"):
    val codec = int *: text *: ascii
    assert(codec.encode((1, "a", "é")).left.exists(_.offset == 2))
    val bad = codec.decode(10, List(cell("00000001"), cell("61"), cell("80")))
    assert(bad.left.exists(e => e.offset == 12 && e.length == 1), bad)

  test("a product decodes exactly its number of cells"):
    val codec = int *: text
    assert(codec.decode(0, List(cell("00000001"))).isLeft)
    assert(codec.decode(0, List(cell("00000001"), cell("61"), cell("01"))).isLeft)

  test(".to maps a product codec to a case class"):
    val codec = (int *: text *: boolean).to[Person]
    assertEquals(
      codec.encode(Person(1, "a", true)),
      Right(List(present("00000001"), present("61"), present("01")))
    )
    assertEquals(
      codec.decode(0, List(cell("00000001"), cell("61"), cell("01"))),
      Right(Person(1, "a", true))
    )
    assertEquals(int.to[Wrapper].decode(0, List(cell("00000007"))), Right(Wrapper(7)))

  test("opt on a product is all nulls"):
    val codec = (int *: text).opt
    assertEquals(codec.encode(None), Right(List(Value.Null, Value.Null)))
    assertEquals(codec.decode(0, List(None, None)), Right(None))
    assertEquals(codec.decode(0, List(cell("00000001"), cell("61"))), Right(Some((1, "a"))))
    assert(codec.decode(0, List(cell("00000001"), None)).isLeft)

  test("imap and eimap"):
    val positive = int.eimap(n => if n > 0 then Right(n) else Left(s"$n is not positive"))(identity)
    assertEquals(positive.dataType, DataType.Int)
    assertEquals(positive.decode(0, List(cell("00000001"))), Right(1))
    assert(
      positive
        .decode(4, List(cell("00000000")))
        .left
        .exists(e => e.offset == 4 && e.message.contains("not positive"))
    )
    assertEquals(int.imap(_.toString)(_.toInt).encode("3"), Right(List(present("00000003"))))
    val emapped = (int *: int).emap((a, b) => if a < b then Right(b - a) else Left("unordered"))
    assert(
      emapped
        .decode(2, List(cell("00000002"), cell("00000001")))
        .left
        .exists(e => e.offset == 2 && e.length == 2)
    )

  // ---- decodeAt: a decoder's cells read in place from a wider row ----------------------------

  /** `cells` with two cells before and one after that are not the decoder's. */
  private def padded(cells: Option[ByteVector]*): Vector[Option[ByteVector]] =
    Vector(cell("ff"), None) ++ cells ++ Vector(cell("ee"))

  test("decodeAt reads a product's cells from its offset in the row"):
    val codec = (int *: text *: boolean).to[Person]
    assertEquals(
      codec.decodeAt(padded(cell("00000001"), cell("61"), cell("01")), 2),
      Right(Person(1, "a", true))
    )
    assertEquals(int.decodeAt(padded(cell("00000007")), 2), Right(7))

  test("decodeAt errors are at their index in the row"):
    val codec = int *: text *: ascii
    val bad   = codec.decodeAt(padded(cell("00000001"), cell("61"), cell("80")), 2)
    assert(bad.left.exists(e => e.offset == 4 && e.length == 1), bad)
    val short = (int *: int).decodeAt(padded(cell("00000001"), cell("0002")), 2)
    assert(short.left.exists(e => e.offset == 3 && e.length == 1), short)
    val emapped  = (int *: int).emap((a, b) => if a < b then Right(b - a) else Left("unordered"))
    val rejected = emapped.decodeAt(padded(cell("00000002"), cell("00000001")), 2)
    assert(rejected.left.exists(e => e.offset == 2 && e.length == 2), rejected)
    assert(int.decodeAt(padded(None), 2).left.exists(e => e.offset == 2), "a null int")

  test("decodeAt of opt looks only at its own cells"):
    val codec = (int *: text).opt
    assertEquals(codec.decodeAt(padded(None, None), 2), Right(None))
    assertEquals(codec.decodeAt(padded(cell("00000001"), cell("61")), 2), Right(Some((1, "a"))))
    assert(codec.decodeAt(padded(cell("00000001"), None), 2).isLeft)

  test("decodeAt of a decoder that only defines decode gives its cells as a list"):
    val pairs = new Decoder[String]:
      def types: List[DataType] = List(DataType.Int, DataType.Int)
      def decode(offset: Int, cells: List[Option[ByteVector]]): Either[Decoder.Error, String] =
        Right(s"$offset:${cells.map(_.fold("null")(_.toHex)).mkString(",")}")
    assertEquals(pairs.decodeAt(padded(cell("01"), None), 2), Right("2:01,null"))
    assertEquals(
      (int *: pairs).decodeAt(padded(cell("00000003"), cell("01"), None), 2),
      Right((3, "3:01,null"))
    )

  test("encoder and decoder combinators"):
    val enc: Encoder[String] = int.contramap(_.length)
    assertEquals(enc.encode("abc"), Right(List(present("00000003"))))
    assertEquals(enc.opt.encode(None), Right(List(Value.Null)))
    val dec: Decoder[String] = int.map(_.toString)
    assertEquals(dec.decode(0, List(cell("00000003"))), Right("3"))
    assertEquals(dec.opt.decode(0, List(None)), Right(None))
    val both: Encoder[(String, Int)] = enc *: int
    assertEquals(both.types, List(DataType.Int, DataType.Int))

  test("list and set: [int] count, then [bytes] elements"):
    assertEquals(list(int).dataType, DataType.List(DataType.Int))
    assertEquals(
      list(int).encode(List(1, 2)),
      Right(List(present("00000002" + "00000004" + "00000001" + "00000004" + "00000002")))
    )
    assertEquals(
      list(int)
        .decode(0, List(cell("00000002" + "00000004" + "00000001" + "00000004" + "00000002"))),
      Right(List(1, 2))
    )
    assertEquals(set(text).dataType, DataType.Set(DataType.Varchar))
    assertEquals(set(text).encode(Set("a")), Right(List(present("00000001" + "00000001" + "61"))))
    assertEquals(list(int).encode(Nil), Right(List(present("00000000"))))

  test("a null collection element fails to encode"):
    assert(list(int.opt).encode(List(Some(1), None)).isLeft)
    assert(list(int.settable).encode(List(Settable.Unset)).isLeft)

  test("map: [int] count, then key and value [bytes]"):
    assertEquals(map(text, int).dataType, DataType.Map(DataType.Varchar, DataType.Int))
    val bytes = "00000001" + "00000001" + "61" + "00000004" + "00000001"
    assertEquals(map(text, int).encode(Map("a" -> 1)), Right(List(present(bytes))))
    assertEquals(map(text, int).decode(0, List(cell(bytes))), Right(Map("a" -> 1)))

  test("nested collections"):
    val codec = list(map(int, set(text)))
    assertEquals(
      codec.dataType,
      DataType.List(DataType.Map(DataType.Int, DataType.Set(DataType.Varchar)))
    )
    val inner = "00000001" + "00000004" + "00000007" + "00000009" + "00000001" + "00000001" + "78"
    val bytes = "00000001" + "%08x".format(inner.length / 2) + inner
    assertEquals(codec.encode(List(Map(7 -> Set("x")))), Right(List(present(bytes))))
    assertEquals(codec.decode(0, List(cell(bytes))), Right(List(Map(7 -> Set("x")))))

  test("vector of a fixed-size type: elements back to back"):
    val codec = vector(float, 2)
    assertEquals(codec.dataType, DataType.Vector(DataType.Float, 2))
    assertEquals(codec.encode(List(1.0f, 2.0f)), Right(List(present("3f800000" + "40000000"))))
    assertEquals(codec.decode(0, List(cell("3f800000" + "40000000"))), Right(List(1.0f, 2.0f)))
    assert(codec.encode(List(1.0f)).isLeft)

  test("vector of a variable-size type: unsigned vint lengths"):
    val codec = vector(text, 2)
    assertEquals(codec.encode(List("a", "bc")), Right(List(present("01" + "61" + "02" + "6263"))))
    assertEquals(codec.decode(0, List(cell("01" + "61" + "02" + "6263"))), Right(List("a", "bc")))

  test("tuple: one [bytes] per component, null components are empty"):
    val codec = tuple(int *: text.opt)
    assertEquals(codec.dataType, DataType.Tuple(List(DataType.Int, DataType.Varchar)))
    assertEquals(codec.length, 1)
    val bytes = "00000004" + "00000001" + "ffffffff"
    assertEquals(codec.encode((1, None)), Right(List(present(bytes))))
    assertEquals(codec.decode(0, List(cell(bytes))), Right((1, None)))
    assertEquals(
      codec.encode((1, Some("a"))),
      Right(List(present("00000004" + "00000001" + "00000001" + "61")))
    )

  test("tuple components: unset fails to encode, a wrong count fails to decode"):
    assert(tuple(int.settable *: int).encode((Settable.Unset, 1)).isLeft)
    val codec = tuple(int *: int)
    assert(codec.decode(0, List(cell("00000004" + "00000001"))).isLeft)
    assert(
      codec
        .decode(0, List(cell("00000004" + "00000001" + "00000004" + "00000002" + "ffffffff")))
        .isLeft
    )

  test("a one-component tuple and a tuple inside a list"):
    assertEquals(tuple(int).dataType, DataType.Tuple(List(DataType.Int)))
    assertEquals(tuple(int).encode(1), Right(List(present("00000004" + "00000001"))))
    val codec   = list(tuple(int *: int))
    val element = "00000004" + "00000001" + "00000004" + "00000002"
    assertEquals(
      codec.encode(List((1, 2))),
      Right(List(present("00000001" + "00000010" + element)))
    )

  test("ValueCodec.apply wraps a scodec codec"):
    val codec = ValueCodec(DataType.Int, hognose.protocol.types.CqlCodecs.int)
    assertEquals(codec.encode(1), Right(List(present("00000001"))))
    assert(codec.decode(0, List(None)).isLeft)
