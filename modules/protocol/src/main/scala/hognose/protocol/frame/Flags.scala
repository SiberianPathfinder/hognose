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

package hognose.protocol.frame

/** The frame header flags byte (spec §2.2).
  *
  * Bits outside the defined flags are preserved as-is: the spec says they must be ignored, not
  * rejected.
  */
opaque type Flags = Int

object Flags:
  val empty: Flags         = 0x00
  val Compression: Flags   = 0x01
  val Tracing: Flags       = 0x02
  val CustomPayload: Flags = 0x04
  val Warning: Flags       = 0x08

  /** v5 only: the client opts into a beta protocol version. This library never sets it. */
  val Beta: Flags = 0x10

  /** Wraps a raw flags byte. Only the low 8 bits are kept. */
  def fromByte(bits: Int): Flags = bits & 0xff

  extension (flags: Flags)
    /** All bits of `other` are set. */
    def has(other: Flags): Boolean = (flags & other) == other

    def |(other: Flags): Flags = flags | other

    /** Clears the bits of `other`. */
    def without(other: Flags): Flags = flags & ~other

    def toByte: Int = flags
