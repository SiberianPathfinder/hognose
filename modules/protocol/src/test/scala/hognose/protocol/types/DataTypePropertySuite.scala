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

package hognose.protocol.types

import munit.ScalaCheckSuite
import org.scalacheck.Prop.forAll
import hognose.protocol.ProtocolVersion
import hognose.protocol.Generators.{classNameDataType, dataType}

/** Roundtrip properties for the `[option]` codec and the marshal class names over generated,
  * arbitrarily nested types.
  */
class DataTypePropertySuite extends ScalaCheckSuite:

  private def roundtrips(version: ProtocolVersion)(dataType: DataType): Boolean =
    val codec = DataType.codec(version)
    codec
      .encode(dataType)
      .flatMap(codec.decode)
      .toOption
      .exists(result => result.value == dataType && result.remainder.isEmpty)

  ProtocolVersion.values.foreach { version =>
    property(s"DataType.codec roundtrips with no remainder ($version)") {
      forAll(dataType)(roundtrips(version))
    }
  }

  property("fromClassName reads back className for every generated type but Custom") {
    forAll(classNameDataType) {
      case DataType.Custom(_) => true
      case other              => DataType.fromClassName(DataType.className(other)).contains(other)
    }
  }

  ProtocolVersion.values.foreach { version =>
    test(s"an empty tuple roundtrips with no remainder ($version)") {
      assert(roundtrips(version)(DataType.Tuple(Nil)))
    }
  }
