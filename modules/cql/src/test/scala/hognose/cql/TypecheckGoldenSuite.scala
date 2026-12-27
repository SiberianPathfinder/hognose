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

import hognose.protocol.message.ColumnSpec
import hognose.protocol.types.DataType
import hognose.protocol.types.DataType.*

/** Which codec types fit which server types, and the exact typecheck message. Do not edit to make
  * an implementation pass: if an expectation here disagrees with the code, the code is wrong.
  */
class TypecheckGoldenSuite extends munit.FunSuite:
  import Typecheck.compatible

  private def column(name: String, dataType: DataType): ColumnSpec =
    ColumnSpec("ks", "users", name, dataType)

  private val addressFields   = scala.List("street" -> Varchar, "zip" -> Int)
  private val address         = Udt("ks", "address", addressFields)
  private val addressWithCity =
    Udt("ks", "address", scala.List("street" -> Varchar, "zip" -> Int, "city" -> Varchar))

  test("equal types are compatible, different simple types are not"):
    assert(compatible(Int, Int))
    assert(compatible(Custom("com.example.Foo"), Custom("com.example.Foo")))
    assert(!compatible(Int, Bigint))
    assert(!compatible(Varchar, Ascii))
    assert(!compatible(Bigint, Counter))
    assert(!compatible(Uuid, Timeuuid))
    assert(!compatible(Custom("com.example.Foo"), Custom("com.example.Bar")))

  test("collections, tuples and vectors compare their elements"):
    assert(compatible(List(Int), List(Int)))
    assert(!compatible(List(Int), List(Bigint)))
    assert(!compatible(List(Int), Set(Int)))
    assert(compatible(Map(Varchar, List(Int)), Map(Varchar, List(Int))))
    assert(!compatible(Map(Varchar, Int), Map(Ascii, Int)))
    assert(compatible(Tuple(scala.List(Int, Varchar)), Tuple(scala.List(Int, Varchar))))
    assert(!compatible(Tuple(scala.List(Int)), Tuple(scala.List(Int, Varchar))))
    assert(compatible(Vector(Float, 3), Vector(Float, 3)))
    assert(!compatible(Vector(Float, 3), Vector(Float, 4)))

  test("a UDT codec may know only the first fields of the server's type"):
    assert(compatible(address, address))
    assert(compatible(address, addressWithCity))
    assert(compatible(List(address), List(addressWithCity)))
    assert(compatible(Udt("ks", "address", scala.List("street" -> Varchar)), addressWithCity))
    assert(!compatible(addressWithCity, address))
    assert(!compatible(Udt("ks", "address", scala.List("zip" -> Int)), address))
    assert(
      !compatible(Udt("ks", "address", scala.List("zip" -> Int, "street" -> Varchar)), address)
    )
    assert(
      !compatible(Udt("ks", "address", scala.List("street" -> Varchar, "zip" -> Bigint)), address)
    )
    assert(!compatible(Udt("other", "address", addressFields), address))
    assert(!compatible(Udt("ks", "place", addressFields), address))

  test("rows cover the longer side"):
    val rows = Typecheck.rows(scala.List(Int), scala.List(column("a", Int), column("b", Varchar)))
    assertEquals(
      rows,
      scala.List(
        TypeRow(0, Some(Int), Some(column("a", Int))),
        TypeRow(1, None, Some(column("b", Varchar)))
      )
    )
    assertEquals(rows.map(_.matches), scala.List(true, false))
    assertEquals(Typecheck.rows(scala.List(Int), Nil).map(_.matches), scala.List(false))
    assertEquals(Typecheck.rows(Nil, Nil), Nil)

  test("a statement that matches passes"):
    assertEquals(
      Typecheck.check(
        "SELECT name FROM users WHERE id = ?",
        scala.List(Int),
        scala.List(column("id", Int)),
        scala.List(Varchar),
        scala.List(column("name", Varchar))
      ),
      Right(())
    )
    assertEquals(Typecheck.check("TRUNCATE users", Nil, Nil, Nil, Nil), Right(()))

  test("a mismatch reports every row of both sides"):
    val result = Typecheck.check(
      "SELECT id, name FROM users WHERE id = ?",
      scala.List(Bigint),
      scala.List(column("id", Int)),
      scala.List(Int),
      scala.List(column("id", Int), column("name", Varchar))
    )
    val error = result.left.toOption.getOrElse(fail("expected a typecheck failure"))
    assertEquals(error.statement, "SELECT id, name FROM users WHERE id = ?")
    assertEquals(error.parameters, scala.List(TypeRow(0, Some(Bigint), Some(column("id", Int)))))
    assertEquals(
      error.getMessage,
      """Statement does not match the server's metadata: SELECT id, name FROM users WHERE id = ?
        |Parameters:
        |✗ 0  id    codec bigint  server int
        |Columns:
        |  0  id    codec int     server int
        |✗ 1  name  codec -       server text""".stripMargin
    )

  test("missing names, an empty section and nested types in the message"):
    val result = Typecheck.check(
      "UPDATE users SET tags = ? WHERE id = ?",
      scala.List(List(address), Int, Int),
      scala.List(column("tags", List(Varchar)), column("id", Int)),
      Nil,
      Nil
    )
    val error = result.left.toOption.getOrElse(fail("expected a typecheck failure"))
    assertEquals(
      error.getMessage,
      """Statement does not match the server's metadata: UPDATE users SET tags = ? WHERE id = ?
        |Parameters:
        |✗ 0  tags  codec list<frozen<ks.address>>  server list<text>
        |  1  id    codec int                       server int
        |✗ 2  -     codec int                       server -
        |Columns:
        |  none""".stripMargin
    )
