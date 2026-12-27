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
import scodec.bits.ByteVector
import scodec.codecs.int16
import hognose.protocol.ProtocolVersion
import hognose.protocol.notation.Notation

import java.nio.ByteBuffer

/** Who sent a frame: the high bit of the version byte. */
enum Direction:
  case Request
  case Response

/** The fixed 9-byte frame header (spec §2), the same in v4 and v5:
  * `<version:byte><flags:byte><stream:short><opcode:byte><length:int>`.
  *
  * @param stream
  *   signed: clients use non-negative ids, the server uses -1 for EVENT frames.
  * @param length
  *   length of the body that follows, in bytes.
  */
final case class FrameHeader(
    version: ProtocolVersion,
    direction: Direction,
    flags: Flags,
    stream: Short,
    opcode: Opcode,
    length: Int
)

object FrameHeader:
  /** Encoded size of a header in bytes. */
  val Size: Int = 9

  /** The version byte: high bit is the direction, low 7 bits the protocol version. */
  private val versionCodec: Codec[(ProtocolVersion, Direction)] = Notation.byte.exmap(
    byte =>
      val number = byte & 0x7f
      ProtocolVersion.fromNumber(number) match
        case None =>
          Attempt.failure(
            Err(
              s"unsupported protocol version $number, supported: ${ProtocolVersion.values.map(_.number).mkString(", ")}"
            )
          )
        case Some(version) =>
          val direction = if (byte & 0x80) != 0 then Direction.Response else Direction.Request
          Attempt.successful((version, direction))
    ,
    (version, direction) =>
      Attempt.successful(direction match
        case Direction.Request  => version.number
        case Direction.Response => 0x80 | version.number)
  )

  /** `[int]` body length, which must not be negative. */
  private val lengthCodec: Codec[Int] = Notation.int.exmap(
    length =>
      if length < 0 then Attempt.failure(Err(s"frame length $length is negative"))
      else Attempt.successful(length),
    length =>
      if length < 0 then Attempt.failure(Err(s"frame length $length is negative"))
      else Attempt.successful(length)
  )

  /** The bytes that [[codec]] encodes `h` to, for a length that is not negative. */
  private[frame] def bytes(h: FrameHeader): ByteVector =
    val version = h.direction match
      case Direction.Request  => h.version.number
      case Direction.Response => 0x80 | h.version.number
    ByteVector.view(
      ByteBuffer
        .allocate(Size)
        .put(version.toByte)
        .put(h.flags.toByte.toByte)
        .putShort(h.stream)
        .put(h.opcode.code.toByte)
        .putInt(h.length)
        .array
    )

  /** Version byte `0x04`/`0x05` for requests and `0x84`/`0x85` for responses. Any other protocol
    * version, an unknown opcode, or a negative length is a decoding error; the error for a wrong
    * version must name the version received. Unknown flag bits are kept (see [[Flags]]).
    */
  val codec: Codec[FrameHeader] =
    (versionCodec :: Notation.byte.xmap[Flags](Flags.fromByte, _.toByte) ::
      int16.xmap[Short](_.toShort, _.toInt) ::
      Opcode.codec :: lengthCodec).xmap(
      { case ((version, direction), flags, stream, opcode, length) =>
        FrameHeader(version, direction, flags, stream, opcode, length)
      },
      h => ((h.version, h.direction), h.flags, h.stream, h.opcode, h.length)
    )
