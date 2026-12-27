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

import com.comcast.ip4s.*
import scodec.bits.*
import hognose.protocol.{CodecAssertions, Consistency, Value}

import java.util.UUID

/** Byte-exact vectors derived by hand from native_protocol_v4.spec §3. Do not edit to make an
  * implementation pass: if a vector here disagrees with the code, the code is wrong.
  */
class NotationGoldenSuite extends munit.FunSuite with CodecAssertions:
  import Notation as N

  test("[int] is a signed 4-byte big-endian integer"):
    assertGolden(N.int, 1, "00000001")
    assertGolden(N.int, -1, "ffffffff")
    assertGolden(N.int, Int.MinValue, "80000000")

  test("[long] is a signed 8-byte big-endian integer"):
    assertGolden(N.long, 1L, "0000000000000001")
    assertGolden(N.long, -2L, "fffffffffffffffe")

  test("[byte] and [short] are unsigned"):
    assertGolden(N.byte, 255, "ff")
    assertGolden(N.short, 65535, "ffff")
    assertGolden(N.short, 0x1234, "1234")
    assertEncodeFails(N.short, -1)
    assertEncodeFails(N.short, 65536)

  test("[string] length counts UTF-8 bytes"):
    assertGolden(N.string, "abc", "0003 616263")
    assertGolden(N.string, "é", "0002 c3a9")
    assertGolden(N.string, "", "0000")
    assertDecodeFails(N.string, "0005 6162")

  test("[long string] has an [int] length"):
    assertGolden(N.longString, "abc", "00000003 616263")

  test("[uuid] is 16 raw bytes"):
    assertGolden(
      N.uuid,
      UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"),
      "00112233445566778899aabbccddeeff"
    )

  test("[string list]"):
    assertGolden(N.stringList, List("a", "bc"), "0002 0001 61 0002 6263")
    assertGolden(N.stringList, Nil, "0000")

  test("[bytes]: negative length is null"):
    assertGolden(N.bytes, None, "ffffffff")
    assertGolden(N.bytes, Some(hex"0102"), "00000002 0102")
    assertGolden(N.bytes, Some(ByteVector.empty), "00000000")
    assertDecodes(N.bytes, "fffffffe", None)
    assertDecodeFails(N.bytes, "00000003 0102")

  test("[value]: -1 is null, -2 is unset, below -2 is an error"):
    assertGolden(N.value, Value.Null, "ffffffff")
    assertGolden(N.value, Value.Unset, "fffffffe")
    assertGolden(N.value, Value.Present(hex"01"), "00000001 01")
    assertGolden(N.value, Value.Present(ByteVector.empty), "00000000")
    assertDecodeFails(N.value, "fffffffd")

  test("[short bytes]"):
    assertGolden(N.shortBytes, hex"cafe", "0002 cafe")

  test("[inet]: size byte, address, [int] port"):
    assertGolden(N.inet, SocketAddress(ip"127.0.0.1", port"9042"), "04 7f000001 00002352")
    assertGolden(
      N.inet,
      SocketAddress(ip"::1", port"9042"),
      "10 00000000000000000000000000000001 00002352"
    )
    assertDecodeFails(N.inet, "05 7f00000100 00002352")
    assertDecodeFails(N.inet, "04 7f000001 00011170") // port 70000

  test("[inetaddr]: size byte and address, no port"):
    assertGolden(N.inetAddr, ip"127.0.0.1", "04 7f000001")
    assertGolden(N.inetAddr, ip"::1", "10 00000000000000000000000000000001")
    assertDecodeFails(N.inetAddr, "05 7f00000100")
    assertDecodeFails(N.inetAddr, "04 7f0000")

  test("[consistency]"):
    assertGolden(N.consistency, Consistency.Any, "0000")
    assertGolden(N.consistency, Consistency.LocalQuorum, "0006")
    assertGolden(N.consistency, Consistency.LocalOne, "000a")
    assertDecodeFails(N.consistency, "00ff")

  test("[string map] (STARTUP body)"):
    assertGolden(
      N.stringMap,
      Map("CQL_VERSION" -> "3.0.0"),
      "0001 000b 43514c5f56455253494f4e 0005 332e302e30"
    )

  test("[string multimap] (SUPPORTED body)"):
    assertGolden(
      N.stringMultimap,
      Map("COMPRESSION" -> List("lz4", "snappy")),
      "0001 000b 434f4d5052455353494f4e 0002 0003 6c7a34 0006 736e61707079"
    )

  test("[bytes map] keeps null values"):
    assertGolden(
      N.bytesMap,
      Map("k" -> Some(hex"01"), "n" -> None),
      "0002 0001 6b 00000001 01 0001 6e ffffffff"
    )
