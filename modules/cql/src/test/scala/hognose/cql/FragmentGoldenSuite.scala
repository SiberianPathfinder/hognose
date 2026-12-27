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
import scodec.bits.*
import hognose.cql.codec.all.*
import hognose.protocol.{Consistency, Value}
import hognose.protocol.types.DataType

import scala.concurrent.duration.*

/** The text, argument types and marker order of `cql"..."` fragments and of statements built from
  * them. The type ascriptions are part of the test. Do not edit to make an implementation pass: if
  * an expectation here disagrees with the code, the code is wrong.
  */
class FragmentGoldenSuite extends munit.FunSuite:

  private def present(hex: String): Value = Value.Present(ByteVector.fromValidHex(hex))
  private val one                         = present("00000001")
  private val two                         = present("00000002")
  private val a                           = present("61")

  test("one encoder is one marker and the fragment's argument"):
    val f: Fragment[Int] = cql"SELECT * FROM users WHERE id = $int"
    assertEquals(f.sql, "SELECT * FROM users WHERE id = ?")
    assertEquals(f.encoder.types, List(DataType.Int))
    assertEquals(f.encoder.encode(1), Right(List(one)))

  test("several encoders make a tuple argument in order"):
    val f: Fragment[(Int, String)] = cql"SELECT * FROM users WHERE id = $int AND name = $text"
    assertEquals(f.sql, "SELECT * FROM users WHERE id = ? AND name = ?")
    assertEquals(f.encoder.encode((1, "a")), Right(List(one, a)))

  test("a multi-column codec writes one marker per column"):
    val f: Fragment[(Int, String, Boolean)] =
      cql"INSERT INTO t (a, b, c) VALUES (${int *: text *: boolean})"
    assertEquals(f.sql, "INSERT INTO t (a, b, c) VALUES (?, ?, ?)")
    assertEquals(f.encoder.length, 3)

  test("a tuple-valued argument stays one element of the argument tuple"):
    val f: Fragment[(Int, (Int, String))] = cql"a = $int AND (b, c) = (${int *: text})"
    assertEquals(f.sql, "a = ? AND (b, c) = (?, ?)")
    assertEquals(f.encoder.encode((1, (2, "a"))), Right(List(one, two, a)))

  test("a collection codec is a single marker"):
    val f: Fragment[List[Int]] = cql"SELECT * FROM t WHERE id IN ${list(int)}"
    assertEquals(f.sql, "SELECT * FROM t WHERE id IN ?")

  test("text without arguments is a Fragment[Void]"):
    val f: Fragment[Void] = cql"TRUNCATE users"
    assertEquals(f.sql, "TRUNCATE users")
    assertEquals(f.encoder.types, Nil)
    assertEquals(f.encoder.encode(Void), Right(Nil))
    val empty: Fragment[Void] = cql""
    assertEquals(empty.sql, "")

  test("spliced fragments bring their markers and arguments"):
    val where                      = cql"WHERE id = $int"
    val f: Fragment[(Int, String)] = cql"SELECT * FROM t $where AND x = $text"
    assertEquals(f.sql, "SELECT * FROM t WHERE id = ? AND x = ?")
    assertEquals(f.encoder.encode((2, "a")), Right(List(two, a)))

  test("spliced fragments without markers add no argument"):
    val from             = cql"FROM users"
    val f: Fragment[Int] = cql"SELECT * $from WHERE id = $int"
    assertEquals(f.sql, "SELECT * FROM users WHERE id = ?")
    val g: Fragment[Void] = cql"SELECT * $from"
    assertEquals(g.sql, "SELECT * FROM users")

  test("#$string splices text without a marker"):
    val table            = "users"
    val f: Fragment[Int] = cql"SELECT * FROM #$table WHERE id = $int"
    assertEquals(f.sql, "SELECT * FROM users WHERE id = ?")
    assertEquals(cql"a # b".sql, "a # b")
    val where = cql"WHERE id = $int"
    assertEquals(cql"a #$where".sql, "a #WHERE id = ?")

  test("anything else is a compile error"):
    assert(compileErrors("cql\"a = ${42}\"").contains("cannot interpolate"))
    assert(compileErrors("cql\"a = ${\"x\"}\"").contains("cannot interpolate"))

  test("stripMargin"):
    val f: Fragment[Int] =
      cql"""SELECT *
           |FROM t WHERE id = $int""".stripMargin
    assertEquals(f.sql, "SELECT *\nFROM t WHERE id = ?")
    assertEquals(cql"a\n  #b".stripMargin('#').sql, "a\nb")

  test("fragments combine with *: and contramap"):
    val f: Fragment[(Int, String)] = cql"a = $int" *: cql" AND b = $text"
    assertEquals(f.sql, "a = ? AND b = ?")
    assertEquals(f.encoder.encode((1, "a")), Right(List(one, a)))
    val g: Fragment[String] = cql"a = $int".contramap(_.length)
    assertEquals(g.encoder.encode("xx"), Right(List(two)))

  test("Fragment.const and markers"):
    val f: Fragment[Void] = Fragment.const("SELECT 1")
    assertEquals(f.sql, "SELECT 1")
    assertEquals(f.encoder.types, Nil)
    assertEquals(Fragment.markers(0), "")
    assertEquals(Fragment.markers(1), "?")
    assertEquals(Fragment.markers(3), "?, ?, ?")

  test("query and command keep the text and codecs, with default options"):
    val q = cql"SELECT name FROM users WHERE id = $int".query(text)
    assertEquals(q.sql, "SELECT name FROM users WHERE id = ?")
    assertEquals(q.encoder.types, List(DataType.Int))
    assertEquals(q.decoder.types, List(DataType.Varchar))
    assertEquals(q.options, StatementOptions.default)
    val c = cql"DELETE FROM users WHERE id = $int".command
    assertEquals(c.sql, "DELETE FROM users WHERE id = ?")
    assertEquals(c.encoder.types, List(DataType.Int))
    assertEquals(c.options, StatementOptions.default)

  test("query and command combinators"):
    val q                             = cql"SELECT id FROM t WHERE id = $int".query(int)
    val mapped: Query[String, String] = q.contramap[String](_.length).map(_.toString)
    assertEquals(mapped.sql, q.sql)
    assertEquals(mapped.encoder.encode("x"), Right(List(one)))
    assertEquals(
      mapped.decoder.decode(0, List(Some(hex"00000002"))),
      Right("2")
    )
    val quorum = q.withOptions(_.copy(consistency = Some(Consistency.Quorum)))
    assertEquals(quorum.options.consistency, Some(Consistency.Quorum))
    val c = cql"DELETE FROM t WHERE id = $int".command
      .contramap[String](_.length)
      .withOptions(_.copy(idempotent = Some(true)))
    assertEquals(c.encoder.encode("x"), Right(List(one)))
    assertEquals(c.options.idempotent, Some(true))

  test("StatementOptions.orElse fills what is unset"):
    val mine     = StatementOptions(consistency = Some(Consistency.One), pageSize = Some(10))
    val defaults = StatementOptions(
      consistency = Some(Consistency.Quorum),
      serialConsistency = Some(Consistency.LocalSerial),
      pageSize = Some(5000),
      idempotent = Some(false),
      timeout = Some(5.seconds),
      tracing = Some(false)
    )
    assertEquals(
      mine.orElse(defaults),
      StatementOptions(
        consistency = Some(Consistency.One),
        serialConsistency = Some(Consistency.LocalSerial),
        pageSize = Some(10),
        idempotent = Some(false),
        timeout = Some(5.seconds),
        tracing = Some(false)
      )
    )
    assertEquals(StatementOptions.default.orElse(defaults), defaults)

  private def values(af: AppliedFragment): Either[Encoder.Error, List[Value]] =
    af.fragment.encoder.encode(af.argument)

  test("applied fragments concatenate text and arguments"):
    val af = cql"SELECT * FROM t WHERE a = $int" (1) |+| cql" AND b = $text" ("a")
    assertEquals(af.sql, "SELECT * FROM t WHERE a = ? AND b = ?")
    assertEquals(values(af), Right(List(one, a)))
    val withConst = af |+| AppliedFragment.const(" LIMIT 10")
    assertEquals(withConst.sql, "SELECT * FROM t WHERE a = ? AND b = ? LIMIT 10")
    assertEquals(values(withConst), Right(List(one, a)))

  test("the empty applied fragment is the identity"):
    val af = cql"a = $int" (2)
    for combined <- List(AppliedFragment.empty |+| af, af |+| AppliedFragment.empty) do
      assertEquals(combined.sql, "a = ?")
      assertEquals(values(combined), Right(List(two)))
    assertEquals(AppliedFragment.empty.sql, "")
    assertEquals(values(AppliedFragment.empty), Right(Nil))

  test("applied fragments with cats: intercalate"):
    val conditions = List(cql"a = $int" (1), cql"b = $int" (2))
    val where      =
      AppliedFragment.const("WHERE ") |+| conditions.intercalate(AppliedFragment.const(" AND "))
    assertEquals(where.sql, "WHERE a = ? AND b = ?")
    assertEquals(values(where), Right(List(one, two)))

  test("Encoder.cons keeps a tuple head as one element"):
    val e: Encoder[(Int, String) *: Int *: EmptyTuple] =
      Encoder.cons(int *: text, Encoder.cons(int, Encoder.emptyTuple))
    assertEquals(e.types, List(DataType.Int, DataType.Varchar, DataType.Int))
    assertEquals(e.encode(((1, "a"), 2)), Right(List(one, a, two)))
    assertEquals(Encoder.emptyTuple.encode(EmptyTuple), Right(Nil))

  test("Void.codec has no columns"):
    assertEquals(Void.codec.types, Nil)
    assertEquals(Void.codec.encode(Void), Right(Nil))
    assertEquals(Void.codec.decode(0, Nil), Right(Void))
    assert(Void.codec.decode(0, List(None)).isLeft)
