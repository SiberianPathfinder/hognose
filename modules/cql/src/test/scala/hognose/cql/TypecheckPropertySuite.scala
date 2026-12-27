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

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll
import hognose.protocol.Generators
import hognose.protocol.message.ColumnSpec
import hognose.protocol.types.DataType

/** Properties of [[Typecheck]] over random CQL types. */
class TypecheckPropertySuite extends ScalaCheckSuite:

  /** A column per type, named by position. */
  private def columnsOf(types: List[DataType]): List[ColumnSpec] =
    types.zipWithIndex.map { (tpe, index) => ColumnSpec("ks", "t", s"c$index", tpe) }

  private val field: Gen[(String, DataType)] = Gen.zip(Gen.identifier, Generators.dataType)

  /** A UDT with a narrower field list and the same UDT with extra fields appended. */
  private val narrowAndWide: Gen[(DataType, DataType)] =
    for
      keyspace <- Gen.identifier
      name     <- Gen.identifier
      fields   <- Gen.listOf(field)
      extra    <- Gen.listOf(field)
    yield (
      DataType.Udt(keyspace, name, fields),
      DataType.Udt(keyspace, name, fields ++ extra)
    )

  property("every type is compatible with itself"):
    forAll(Generators.dataType)(tpe => Typecheck.compatible(tpe, tpe))

  property("a UDT is compatible with the same UDT plus extra trailing fields"):
    forAll(narrowAndWide) { (narrow, wide) => Typecheck.compatible(narrow, wide) }

  property("the wider UDT is not compatible with the narrower one when fields were added"):
    forAll(narrowAndWide) { (narrow, wide) =>
      (narrow, wide) match
        case (DataType.Udt(_, _, narrowFields), DataType.Udt(_, _, wideFields)) =>
          narrowFields.length == wideFields.length || !Typecheck.compatible(wide, narrow)
        case _ => true
    }

  property("a matching statement passes the check"):
    forAll(Gen.listOf(Generators.dataType), Gen.listOf(Generators.dataType)) { (encoder, decoder) =>
      Typecheck.check(
        "SELECT * FROM t",
        encoder,
        columnsOf(encoder),
        decoder,
        columnsOf(decoder)
      ) == Right(())
    }

  property("check passes iff every row of both sides matches"):
    forAll(
      Gen.listOf(Generators.dataType),
      Gen.listOf(Generators.dataType),
      Gen.listOf(Generators.dataType),
      Gen.listOf(Generators.dataType)
    ) { (encoder, variables, decoder, columns) =>
      val variableColumns = columnsOf(variables)
      val resultColumns   = columnsOf(columns)
      val allMatch        =
        Typecheck.rows(encoder, variableColumns).forall(_.matches) &&
          Typecheck.rows(decoder, resultColumns).forall(_.matches)
      Typecheck
        .check("S", encoder, variableColumns, decoder, resultColumns)
        .isRight == allMatch
    }
