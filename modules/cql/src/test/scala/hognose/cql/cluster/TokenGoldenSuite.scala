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

package hognose.cql.cluster

import scodec.bits.*
import hognose.protocol.Value

/** Tokens as Cassandra 5.0.9 computes them (`SELECT k, token(k) FROM ...` on a single node), and
  * routing keys as `CompositeType` serializes them.
  */
class TokenGoldenSuite extends munit.FunSuite:

  /** Blob keys of every length from 1 to 17 bytes and of 31 to 33 bytes, so that every tail length
    * and one or two whole blocks are covered. The first family has only bytes below 0x80; in the
    * second every byte has the high bit set, which Cassandra's tail reads as negative.
    */
  private val blobs: List[(ByteVector, Long)] = List(
    hex"01"                                                               -> 8849112093580131862L,
    hex"0108"                                                             -> 6715211867799817751L,
    hex"01080f"                                                           -> -3992513544231206546L,
    hex"01080f16"                                                         -> -2332875360647278883L,
    hex"01080f161d"                                                       -> -6806731078979927280L,
    hex"01080f161d242b"                                                   -> -1040267100968060860L,
    hex"01080f161d242b32"                                                 -> -4352380292478627060L,
    hex"01080f161d242b3239"                                               -> -2758537577358121862L,
    hex"01080f161d242b323940"                                             -> 5763141434110303880L,
    hex"01080f161d242b32394047"                                           -> 866239410650408862L,
    hex"01080f161d242b323940474e"                                         -> 2493705492053180485L,
    hex"01080f161d242b323940474e55"                                       -> -1050905619364602302L,
    hex"01080f161d242b323940474e555c"                                     -> 6886887346139306183L,
    hex"01080f161d242b323940474e555c63"                                   -> 5487253069424274615L,
    hex"01080f161d242b323940474e555c636a"                                 -> 5974924863998774697L,
    hex"01080f161d242b323940474e555c636a71"                               -> 4618441002359430576L,
    hex"01080f161d242b323940474e555c636a71787f060d141b222930373e454c53"   -> -1530013062990753578L,
    hex"01080f161d242b323940474e555c636a71787f060d141b222930373e454c535a" -> 3080104708146226506L,
    hex"01080f161d242b323940474e555c636a71787f060d141b222930373e454c535a61" -> 6312488561013802850L,
    hex"80"                                                               -> -5284281814142962636L,
    hex"808d"                                                             -> -8106858081667533023L,
    hex"808d9a"                                                           -> -1449239257052206540L,
    hex"808d9aa7"                                                         -> 7603188005112267288L,
    hex"808d9aa7b4"                                                       -> 1636451339044033931L,
    hex"808d9aa7b4c1"                                                     -> -1399314896269495332L,
    hex"808d9aa7b4c1ce"                                                   -> -7936655621128747651L,
    hex"808d9aa7b4c1cedb"                                                 -> -7335430854688646761L,
    hex"808d9aa7b4c1cedbe8"                                               -> 4764968196950823610L,
    hex"808d9aa7b4c1cedbe8f5"                                             -> 752440585756834036L,
    hex"808d9aa7b4c1cedbe8f582"                                           -> -8226664796189289455L,
    hex"808d9aa7b4c1cedbe8f5828f"                                         -> -3779781187377688999L,
    hex"808d9aa7b4c1cedbe8f5828f9c"                                       -> -270564926686972739L,
    hex"808d9aa7b4c1cedbe8f5828f9ca9"                                     -> -8895222014899970878L,
    hex"808d9aa7b4c1cedbe8f5828f9ca9b6"                                   -> -8531570520960381334L,
    hex"808d9aa7b4c1cedbe8f5828f9ca9b6c3"                                 -> -7069070112194642540L,
    hex"808d9aa7b4c1cedbe8f5828f9ca9b6c3d0"                               -> 5823318816607331898L,
    hex"808d9aa7b4c1cedbe8f5828f9ca9b6c3d0ddeaf784919eabb8c5d2dfecf986"   -> -6926715720393397664L,
    hex"808d9aa7b4c1cedbe8f5828f9ca9b6c3d0ddeaf784919eabb8c5d2dfecf98693" -> -5266519298987357990L,
    hex"808d9aa7b4c1cedbe8f5828f9ca9b6c3d0ddeaf784919eabb8c5d2dfecf98693a0" -> 2941511486383365925L
  )

  test("the tokens of blob keys match Cassandra's"):
    blobs.foreach { (key, token) =>
      assertEquals(Token.of(key), Token(token), key.toHex)
    }

  test("the tokens of int keys match Cassandra's"):
    val ints = List(
      0            -> -3485513579396041028L,
      1            -> -4069959284402364209L,
      -1           -> 7297452126230313552L,
      42           -> -7160136740246525330L,
      Int.MaxValue -> -765994672030311617L,
      Int.MinValue -> -420533958509279465L
    )
    ints.foreach { (key, token) =>
      assertEquals(Token.of(ByteVector.fromInt(key)), Token(token), key.toString)
    }

  test("the tokens of text keys match Cassandra's"):
    val texts = List(
      "a"         -> -8839064797231613815L,
      "hognose"   -> -5848401130733383606L,
      "κασσάνδρα" -> 249444377297331152L
    )
    texts.foreach { (key, token) =>
      assertEquals(Token.of(ByteVector.encodeUtf8(key).toOption.get), Token(token), key)
    }

  test("an empty key has the minimum token"):
    assertEquals(Token.of(ByteVector.empty), Token(Long.MinValue))

  test("the tokens of composite keys match Cassandra's (PRIMARY KEY ((a int, b text), c))"):
    val composite = List(
      (1, "x")      -> 746584927563629270L,
      (-7, "hello") -> -3158579712657901415L,
      (0, "")       -> -563438358764499116L
    )
    composite.foreach { case ((a, b), token) =>
      val values = List(
        Value.Present(ByteVector.fromInt(a)),
        Value.Present(ByteVector.encodeUtf8(b).toOption.get)
      )
      val key = RoutingKey.of(List(0, 1), values)
      assertEquals(key.map(Token.of), Some(Token(token)), s"($a, $b)")
    }

  test("tokens are ordered by value"):
    assertEquals(
      List(Token(3), Token(-1), Token(Long.MinValue)).sorted,
      List(Token(Long.MinValue), Token(-1), Token(3))
    )

  test("parse reads decimal longs only"):
    assertEquals(Token.parse("-9223372036854775808"), Some(Token(Long.MinValue)))
    assertEquals(Token.parse("9223372036854775807"), Some(Token(Long.MaxValue)))
    assertEquals(Token.parse("42"), Some(Token(42)))
    assertEquals(Token.parse(""), None)
    assertEquals(Token.parse("1.5"), None)
    assertEquals(Token.parse("9223372036854775808"), None)
    assertEquals(Token.parse("0x10"), None)

  test("a single-component routing key is the value itself"):
    assertEquals(RoutingKey.of(List(0), List(Value.Present(hex"0102"))), Some(hex"0102"))
    assertEquals(
      RoutingKey.of(List(1), List(Value.Present(hex"aa"), Value.Present(hex"bbcc"))),
      Some(hex"bbcc")
    )
    assertEquals(
      RoutingKey.of(List(0), List(Value.Present(ByteVector.empty))),
      Some(ByteVector.empty)
    )
    val big = ByteVector.fill(70000)(1)
    assertEquals(RoutingKey.of(List(0), List(Value.Present(big))), Some(big))

  test("a composite routing key has [short length][bytes][0x00] per component, in index order"):
    val values = List(Value.Present(hex"01"), Value.Present(hex"ff"), Value.Present(hex"0203"))
    assertEquals(RoutingKey.of(List(2, 0), values), Some(hex"0002020300" ++ hex"00010100"))
    assertEquals(
      RoutingKey.of(List(0, 1), List(Value.Present(ByteVector.empty), Value.Present(hex"aa"))),
      Some(hex"000000" ++ hex"0001aa00")
    )

  test("no routing key without indices, out of range, for null or unset, or for a huge component"):
    val one = List(Value.Present(hex"01"))
    assertEquals(RoutingKey.of(Nil, one), None)
    assertEquals(RoutingKey.of(List(1), one), None)
    assertEquals(RoutingKey.of(List(-1), one), None)
    assertEquals(RoutingKey.of(List(0), List(Value.Null)), None)
    assertEquals(RoutingKey.of(List(0), List(Value.Unset)), None)
    assertEquals(RoutingKey.of(List(0, 1), List(Value.Present(hex"01"), Value.Null)), None)
    val huge = Value.Present(ByteVector.fill(65536)(1))
    assertEquals(RoutingKey.of(List(0, 1), List(Value.Present(hex"01"), huge)), None)
    val largest = Value.Present(ByteVector.fill(65535)(1))
    assertEquals(
      RoutingKey.of(List(0, 1), List(Value.Present(hex"01"), largest)).map(_.size),
      Some(65542L)
    )
