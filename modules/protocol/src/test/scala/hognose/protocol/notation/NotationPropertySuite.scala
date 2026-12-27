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

package hognose.protocol.notation

import munit.ScalaCheckSuite
import org.scalacheck.{Arbitrary, Gen}
import org.scalacheck.Prop.forAll
import scodec.Codec
import scodec.bits.ByteVector
import hognose.protocol.Generators.*

/** Roundtrip and range properties for the primitive notations (spec §3). */
class NotationPropertySuite extends ScalaCheckSuite:
  import Notation as N

  /** `decode(encode(a))` gives back `a` and consumes every bit. */
  private def roundtrips[A](codec: Codec[A])(a: A): Boolean =
    codec
      .encode(a)
      .flatMap(codec.decode)
      .toOption
      .exists(result => result.value == a && result.remainder.isEmpty)

  private def roundtripProperty[A](name: String, gen: Gen[A], codec: Codec[A]): Unit =
    property(s"$name roundtrips")(forAll(gen)(a => roundtrips(codec)(a)))

  private val longUtf8: Gen[String] = Gen.oneOf(
    Gen.choose(65536, 70000).map("a" * _),
    Gen.choose(32768, 40000).map("é" * _)
  )

  roundtripProperty("[int]", Arbitrary.arbInt.arbitrary, N.int)
  roundtripProperty("[long]", Arbitrary.arbLong.arbitrary, N.long)
  roundtripProperty("[byte]", Gen.choose(0, 255), N.byte)
  roundtripProperty("[short]", Gen.choose(0, 65535), N.short)
  roundtripProperty("[string]", utf8String, N.string)
  roundtripProperty("[long string]", Gen.oneOf(utf8String, longUtf8), N.longString)
  roundtripProperty("[uuid]", uuid, N.uuid)
  roundtripProperty("[string list]", Gen.listOf(utf8String), N.stringList)
  roundtripProperty("[bytes]", Gen.option(byteVector), N.bytes)
  roundtripProperty("[value]", value, N.value)
  roundtripProperty("[short bytes]", byteVector, N.shortBytes)
  roundtripProperty("[inet]", socketAddress, N.inet)
  roundtripProperty("[consistency]", consistency, N.consistency)
  roundtripProperty(
    "[string map]",
    Gen.mapOf(Gen.zip(utf8String, utf8String)),
    N.stringMap
  )
  roundtripProperty(
    "[string multimap]",
    Gen.mapOf(Gen.zip(utf8String, Gen.listOf(utf8String))),
    N.stringMultimap
  )
  roundtripProperty(
    "[bytes map]",
    Gen.mapOf(Gen.zip(utf8String, Gen.option(byteVector))),
    N.bytesMap
  )
  roundtripProperty(
    "shortList",
    Gen.listOf(Gen.choose(0, 255)),
    N.shortList(N.byte)
  )

  property("[short] encoding fails outside 0..65535") {
    forAll(Gen.oneOf(Gen.choose(Int.MinValue, -1), Gen.choose(65536, Int.MaxValue))) { n =>
      N.short.encode(n).isFailure
    }
  }

  property("[string] encoding fails above 65535 UTF-8 bytes") {
    forAll(longUtf8) { s =>
      N.string.encode(s).isFailure
    }
  }

  test("[string] accepts exactly 65535 UTF-8 bytes"):
    assert(N.string.encode("a" * 65535).isSuccessful)

  property("[value] decoding fails for every length below -2") {
    forAll(Gen.choose(Int.MinValue, -3), byteVector) { (n, tail) =>
      N.value.decode((ByteVector.fromInt(n) ++ tail).bits).isFailure
    }
  }
