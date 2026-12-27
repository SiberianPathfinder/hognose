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

import scodec.{Attempt, Codec, Err}
import hognose.protocol.notation.Notation

/** Message opcode (spec §2.4), a `[byte]` in the frame header. 0x04 (CREDENTIALS, protocol v1) is
  * not part of v4.
  */
enum Opcode(val code: Int):
  case Error         extends Opcode(0x00)
  case Startup       extends Opcode(0x01)
  case Ready         extends Opcode(0x02)
  case Authenticate  extends Opcode(0x03)
  case Options       extends Opcode(0x05)
  case Supported     extends Opcode(0x06)
  case Query         extends Opcode(0x07)
  case Result        extends Opcode(0x08)
  case Prepare       extends Opcode(0x09)
  case Execute       extends Opcode(0x0a)
  case Register      extends Opcode(0x0b)
  case Event         extends Opcode(0x0c)
  case Batch         extends Opcode(0x0d)
  case AuthChallenge extends Opcode(0x0e)
  case AuthResponse  extends Opcode(0x0f)
  case AuthSuccess   extends Opcode(0x10)

object Opcode:
  private val byCode: Map[Int, Opcode] = values.map(op => op.code -> op).toMap

  def fromCode(code: Int): Option[Opcode] = byCode.get(code)

  /** One unsigned byte. Unknown codes are a decoding error. */
  val codec: Codec[Opcode] = Notation.byte.exmap(
    code => Attempt.fromOption(fromCode(code), Err(s"unknown opcode 0x${code.toHexString}")),
    op => Attempt.successful(op.code)
  )
