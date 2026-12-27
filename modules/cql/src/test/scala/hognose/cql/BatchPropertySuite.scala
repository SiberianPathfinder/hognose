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

/** Batches: `describe` lists the first statements in order, and `++` concatenates the commands
  * associatively.
  */
class BatchPropertySuite extends ScalaCheckSuite:

  /** A command without markers, bound to no arguments, whose text is `sql`. */
  private val bound: Gen[BoundCommand] =
    Gen.alphaNumStr.map(sql => Command(sql, Void.codec)(Void))

  private val commands: Gen[List[BoundCommand]] = Gen.listOf(bound)

  property("describe counts every statement and lists the first ones in order"):
    forAll(commands) { cs =>
      val sqls = cs.map(_.command.sql)
      Batch.logged(cs*).describe ==
        s"BATCH of ${sqls.size} statements: ${sqls.take(10).mkString("; ")}" +
        (if sqls.size > 10 then "; ..." else "")
    }

  property("++ is associative on the commands"):
    forAll(commands, commands, commands) { (x, y, z) =>
      val a = Batch.logged(x*)
      val b = Batch.unlogged(y*)
      val c = Batch.counter(z*)
      ((a ++ b) ++ c).commands == (a ++ (b ++ c)).commands
    }
