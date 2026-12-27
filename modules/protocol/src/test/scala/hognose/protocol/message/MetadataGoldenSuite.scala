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

package hognose.protocol.message

import scodec.bits.*
import hognose.protocol.CodecAssertions
import hognose.protocol.ProtocolVersion.V4
import hognose.protocol.types.DataType

/** Byte-exact Rows and Prepared metadata vectors from native_protocol_v4.spec §4.2.5.2 and
  * §4.2.5.4. Do not edit to make an implementation pass.
  */
class MetadataGoldenSuite extends munit.FunSuite with CodecAssertions:

  private val a = ColumnSpec("ks", "t", "a", DataType.Int)
  private val b = ColumnSpec("ks", "t", "b", DataType.Varchar)

  test("rows metadata: global spec, per-column spec, no metadata"):
    assertGolden(
      RowsMetadata.codec(V4),
      RowsMetadata(2, None, Some(List(a, b))),
      "00000001 00000002 0002 6b73 0001 74 0001 61 0009 0001 62 000d"
    )
    assertGolden(
      RowsMetadata.codec(V4),
      RowsMetadata(1, Some(hex"cafe"), Some(List(a))),
      "00000003 00000001 00000002 cafe 0002 6b73 0001 74 0001 61 0009"
    )
    assertGolden(RowsMetadata.codec(V4), RowsMetadata.empty, "00000004 00000000")
    assertEncodeFails(RowsMetadata.codec(V4), RowsMetadata(3, None, Some(List(a))))
    assertDecodeFails(RowsMetadata.codec(V4), "00000008 00000000")

  test("prepared metadata"):
    assertGolden(
      PreparedMetadata.codec(V4),
      PreparedMetadata(List(1, 0), List(a, b.copy(table = "u"))),
      "00000000 00000002 00000002 0001 0000 0002 6b73 0001 74 0001 61 0009 0002 6b73 0001 75 0001 62 000d"
    )
    assertDecodeFails(PreparedMetadata.codec(V4), "00000002 00000000 00000000")
