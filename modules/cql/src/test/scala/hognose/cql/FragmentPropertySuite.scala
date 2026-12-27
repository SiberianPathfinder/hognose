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
import munit.ScalaCheckSuite
import org.scalacheck.{Arbitrary, Gen}
import org.scalacheck.Prop.forAll
import hognose.cql.codec.all.*
import hognose.protocol.{Generators, Value}

/** Applied fragments: `|+|` is associative with `empty` as identity, the markers in the text match
  * the encoder, and `combineAll` concatenates the values in order.
  */
class FragmentPropertySuite extends ScalaCheckSuite:

  /** The text and the encoded argument: what a statement built from the fragment would send. */
  private def key(af: AppliedFragment): (String, Either[Encoder.Error, List[Value]]) =
    (af.sql, af.fragment.encoder.encode(af.argument))

  private def values(af: AppliedFragment): Either[Encoder.Error, List[Value]] =
    af.fragment.encoder.encode(af.argument)

  /** Text with no `?` in it, so every `?` in a generated statement is a marker. */
  private val markerFreeText: Gen[String] =
    Gen.listOf(Gen.oneOf("abc XYZ019_=,()'\n".toList)).map(_.mkString)

  private val intFragment: Gen[AppliedFragment] =
    Arbitrary.arbInt.arbitrary.map(n => cql"a = $int" (n))

  private val textFragment: Gen[AppliedFragment] =
    Generators.utf8String.map(s => cql"b = $text" (s))

  private val constFragment: Gen[AppliedFragment] =
    markerFreeText.map(AppliedFragment.const)

  private val applied: Gen[AppliedFragment] =
    Gen.oneOf(intFragment, textFragment, constFragment)

  property("|+| is associative"):
    forAll(applied, applied, applied) { (x, y, z) =>
      key((x |+| y) |+| z) == key(x |+| (y |+| z))
    }

  property("empty is an identity of |+|"):
    forAll(applied) { x =>
      key(AppliedFragment.empty |+| x) == key(x) && key(x |+| AppliedFragment.empty) == key(x)
    }

  property("the number of ? in the text is the number of markers"):
    forAll(applied) { x => x.sql.count(_ == '?') == x.fragment.encoder.length }

  property("combineAll concatenates the text and the values in order"):
    forAll(Gen.listOf(applied)) { fragments =>
      val combined = fragments.combineAll
      combined.sql == fragments.map(_.sql).mkString &&
      values(combined) == fragments.traverse(values).map(_.flatten)
    }
