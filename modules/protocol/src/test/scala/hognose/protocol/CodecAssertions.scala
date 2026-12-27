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

import munit.{Assertions, Location}
import scodec.Codec
import scodec.bits.ByteVector

/** Shared assertions for codec tests: exact bytes on encode, full consumption on decode. */
trait CodecAssertions extends Assertions:

  def assertEncodes[A](codec: Codec[A], value: A, hex: String)(using Location): Unit =
    val expected = ByteVector.fromValidHex(hex.filterNot(_.isWhitespace))
    assertEquals(codec.encode(value).require.bytes, expected)

  def assertDecodes[A](codec: Codec[A], hex: String, expected: A)(using Location): Unit =
    val bytes  = ByteVector.fromValidHex(hex.filterNot(_.isWhitespace))
    val result = codec.decode(bytes.bits).require
    assertEquals(result.value, expected)
    assert(result.remainder.isEmpty, s"unconsumed bits: ${result.remainder.toHex}")

  def assertGolden[A](codec: Codec[A], value: A, hex: String)(using Location): Unit =
    assertEncodes(codec, value, hex)
    assertDecodes(codec, hex, value)

  def assertDecodeFails[A](codec: Codec[A], hex: String)(using Location): Unit =
    val bytes = ByteVector.fromValidHex(hex.filterNot(_.isWhitespace))
    assert(codec.decode(bytes.bits).isFailure, s"expected decoding of $hex to fail")

  def assertEncodeFails[A](codec: Codec[A], value: A)(using Location): Unit =
    assert(codec.encode(value).isFailure, s"expected encoding of $value to fail")
