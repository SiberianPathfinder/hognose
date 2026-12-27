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

import cats.effect.IO
import cats.effect.testkit.TestControl
import scodec.bits.*

import scala.concurrent.duration.*

/** Paging states, timestamps and the messages of the cql exceptions. Do not edit to make an
  * implementation pass: if an expectation here disagrees with the code, the code is wrong.
  */
class SessionValuesGoldenSuite extends munit.CatsEffectSuite:

  test("paging states are URL-safe base64 without padding"):
    assertEquals(PagingState(hex"0102ff").toBase64, "AQL_")
    assertEquals(PagingState(hex"fb").toBase64, "-w")
    assertEquals(PagingState.fromBase64("AQL_"), Some(PagingState(hex"0102ff")))
    assertEquals(PagingState.fromBase64("-w"), Some(PagingState(hex"fb")))
    assertEquals(PagingState.fromBase64("a+b/"), None)
    assertEquals(PagingState.fromBase64("!"), None)

  test("monotonic timestamps follow the clock and never repeat"):
    val program =
      for
        generator <- TimestampGenerator.monotonic[IO]
        a         <- generator.next
        b         <- generator.next
        _         <- IO.sleep(1.second)
        c         <- generator.next
        d         <- generator.next
      yield List(a, b, c, d)
    TestControl
      .executeEmbed(program)
      .assertEquals(List(Some(0L), Some(1L), Some(1000000L), Some(1000001L)))

  test("the server generator sends none"):
    TimestampGenerator.server[IO].next.assertEquals(None)

  test("exception messages"):
    assertEquals(
      EncodeException("INSERT ?", Encoder.Error(2, "bad")).getMessage,
      "Cannot encode bind marker 2 of: INSERT ?\n  bad"
    )
    assertEquals(
      DecodeException("SELECT a, b", 7, Decoder.Error(1, 2, "bad")).getMessage,
      "Cannot decode row 7, columns 1 to 2 of: SELECT a, b\n  bad"
    )
    assertEquals(
      UnexpectedRowCount("SELECT a", "at most one row", 2).getMessage,
      "Expected at most one row, got 2 of: SELECT a"
    )
    assertEquals(
      UnexpectedResult("SELECT a", "Void").getMessage,
      "Unexpected Void result of: SELECT a"
    )
    val exceptions: List[CqlException] = List(
      EncodeException("s", Encoder.Error(0, "m")),
      UnexpectedResult("s", "Void"),
      TypecheckException("s", Nil, Nil)
    )
    assertEquals(exceptions.map(_.statement), List("s", "s", "s"))

  test("exception messages hide the passwords of statements"):
    val cql = "CREATE USER bob WITH PASSWORD 's3cret'"
    List(
      EncodeException(cql, Encoder.Error(0, "m")),
      DecodeException(cql, 0, Decoder.Error(0, 1, "m")),
      UnexpectedRowCount(cql, "exactly one row", 0),
      UnexpectedResult(cql, "Void"),
      KeyspaceChanged(cql, None, None),
      TypecheckException(cql, Nil, Nil)
    ).foreach(e => assert(!e.getMessage.contains("s3cret"), e.getMessage))
