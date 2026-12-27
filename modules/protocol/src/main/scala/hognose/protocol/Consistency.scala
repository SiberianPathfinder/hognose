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

package hognose.protocol

/** Consistency level (spec §3 `[consistency]`), encoded as a `[short]`. */
enum Consistency(val code: Int):
  case Any         extends Consistency(0x0000)
  case One         extends Consistency(0x0001)
  case Two         extends Consistency(0x0002)
  case Three       extends Consistency(0x0003)
  case Quorum      extends Consistency(0x0004)
  case All         extends Consistency(0x0005)
  case LocalQuorum extends Consistency(0x0006)
  case EachQuorum  extends Consistency(0x0007)
  case Serial      extends Consistency(0x0008)
  case LocalSerial extends Consistency(0x0009)
  case LocalOne    extends Consistency(0x000a)

object Consistency:
  private val byCode: Map[Int, Consistency] = values.map(c => c.code -> c).toMap

  def fromCode(code: Int): Option[Consistency] = byCode.get(code)
