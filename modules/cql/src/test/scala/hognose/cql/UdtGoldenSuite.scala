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
import hognose.protocol.types.DataType

/** UDT values (native_protocol_v4.spec §6.21) and how the codec copes with fields added on the
  * server. Do not edit to make an implementation pass: if a vector here disagrees with the code,
  * the code is wrong.
  */
class UdtGoldenSuite extends munit.FunSuite:

  private def present(hex: String): Value           = Value.Present(ByteVector.fromValidHex(hex))
  private def cell(hex: String): Option[ByteVector] = Some(ByteVector.fromValidHex(hex))

  final case class Address(street: String, zip: Option[Int])

  private val address: ValueCodec[Address] =
    udt("shop", "address")(field("street", text) *: field("zip", int.opt)).to[Address]

  test("a UDT has its keyspace, name and fields in order"):
    assertEquals(
      address.dataType,
      DataType.Udt("shop", "address", List("street" -> DataType.Varchar, "zip" -> DataType.Int))
    )
    assertEquals(address.length, 1)

  test("one [bytes] per field, null fields are empty"):
    assertEquals(
      address.encode(Address("a", Some(1))),
      Right(List(present("00000001" + "61" + "00000004" + "00000001")))
    )
    assertEquals(
      address.encode(Address("a", None)),
      Right(List(present("00000001" + "61" + "ffffffff")))
    )
    assertEquals(
      address.decode(0, List(cell("00000001" + "61" + "00000004" + "00000001"))),
      Right(Address("a", Some(1)))
    )

  test("missing trailing components decode as null fields"):
    assertEquals(address.decode(0, List(cell("00000001" + "61"))), Right(Address("a", None)))
    val strict = udt("shop", "address")(field("street", text) *: field("zip", int))
    assert(strict.decode(0, List(cell("00000001" + "61"))).isLeft)

  test("components of fields the codec does not know are ignored"):
    assertEquals(
      address.decode(
        0,
        List(cell("00000001" + "61" + "00000004" + "00000001" + "00000001" + "78" + "ffffffff"))
      ),
      Right(Address("a", Some(1)))
    )

  test("an unset field fails to encode"):
    val codec = udt("shop", "point")(field("x", int.settable) *: field("y", int))
    assert(codec.encode((Settable.Unset, 1)).isLeft)
    assertEquals(
      codec.encode((Settable.Null, 1)),
      Right(List(present("ffffffff" + "00000004" + "00000001")))
    )

  test("a one-field UDT"):
    val codec = udt("shop", "tag")(field("label", text))
    assertEquals(codec.dataType, DataType.Udt("shop", "tag", List("label" -> DataType.Varchar)))
    assertEquals(codec.encode("x"), Right(List(present("00000001" + "78"))))

  test("UDTs nest in collections and in other UDTs"):
    val addresses = list(address)
    assertEquals(addresses.dataType, DataType.List(address.dataType))
    val element = "00000001" + "61" + "ffffffff"
    assertEquals(
      addresses.encode(List(Address("a", None))),
      Right(List(present("00000001" + "00000009" + element)))
    )
    val person = udt("shop", "person")(field("name", text) *: field("home", address))
    assertEquals(
      person.encode(("b", Address("a", None))),
      Right(List(present("00000001" + "62" + "00000009" + element)))
    )
