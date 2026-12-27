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

import com.comcast.ip4s.{IpAddress, Port, SocketAddress}
import scodec.{Attempt, Codec, DecodeResult, Err, SizeBound}
import scodec.bits.{BitVector, ByteVector}
import scodec.codecs as C
import hognose.protocol.{Consistency, Value}

import java.util.UUID

/** Codecs for the primitive notations of the native protocol (spec §3), identical in v4 and v5.
  *
  * All integers are big-endian. `[short]` is unsigned. Every codec must reject malformed input with
  * a descriptive `scodec.Err` and never throw.
  */
object Notation:

  /** `[int]`: 4-byte signed integer. */
  val int: Codec[Int] = C.int32

  /** `[long]`: 8-byte signed integer. */
  val long: Codec[Long] = C.int64

  /** `[byte]`: 1-byte unsigned integer (0..255). */
  val byte: Codec[Int] = C.uint8

  /** `[short]`: 2-byte unsigned integer (0..65535). */
  val short: Codec[Int] = C.uint16

  /** `[string]`: `[short]` n followed by n bytes of UTF-8. n counts bytes, not characters. */
  val string: Codec[String] = C.variableSizeBytes(short, C.utf8)

  /** `[long string]`: `[int]` n followed by n bytes of UTF-8. */
  val longString: Codec[String] = C.variableSizeBytes(int, C.utf8)

  /** `[uuid]`: 16 bytes. */
  val uuid: Codec[UUID] = C.uuid

  /** `[string list]`: `[short]` n followed by n `[string]`. */
  val stringList: Codec[List[String]] = shortList(string)

  /** `[bytes]`: `[int]` n followed by n bytes. Any negative n decodes as `None`; `None` encodes as
    * n = -1.
    */
  val bytes: Codec[Option[ByteVector]] = new Codec[Option[ByteVector]]:
    def sizeBound: SizeBound = SizeBound.atLeast(32L)

    def encode(value: Option[ByteVector]): Attempt[BitVector] = value match
      case None     => int.encode(-1)
      case Some(bv) => lengthPrefixed(bv)

    def decode(bits: BitVector): Attempt[DecodeResult[Option[ByteVector]]] =
      int.decode(bits).flatMap { case DecodeResult(n, rest) =>
        if n < 0 then Attempt.successful(DecodeResult[Option[ByteVector]](None, rest))
        else body[Option[ByteVector]](n, rest)(Some(_))
      }

  /** `[value]`: `[int]` n followed by n bytes. n = -1 is [[Value.Null]], n = -2 is [[Value.Unset]],
    * n < -2 is a decoding error.
    */
  val value: Codec[Value] = new Codec[Value]:
    def sizeBound: SizeBound = SizeBound.atLeast(32L)

    def encode(v: Value): Attempt[BitVector] = v match
      case Value.Null       => int.encode(-1)
      case Value.Unset      => int.encode(-2)
      case Value.Present(b) => lengthPrefixed(b)

    def decode(bits: BitVector): Attempt[DecodeResult[Value]] =
      int.decode(bits).flatMap {
        case DecodeResult(-1, rest) => Attempt.successful(DecodeResult[Value](Value.Null, rest))
        case DecodeResult(-2, rest) => Attempt.successful(DecodeResult[Value](Value.Unset, rest))
        case DecodeResult(n, _) if n < -2 =>
          Attempt.failure(
            Err(s"[value] has invalid negative length $n (only -1 and -2 are allowed)")
          )
        case DecodeResult(n, rest) => body[Value](n, rest)(Value.Present(_))
      }

  /** `[short bytes]`: `[short]` n followed by n bytes. */
  val shortBytes: Codec[ByteVector] = C.variableSizeBytes(short, C.bytes)

  /** `[inet]`: one byte with the address size (4 or 16), the address bytes, then an `[int]` port.
    * Any other size or a port outside 0..65535 is a decoding error.
    */
  val inet: Codec[SocketAddress[IpAddress]] = new Codec[SocketAddress[IpAddress]]:
    def sizeBound: SizeBound = SizeBound.atLeast(40L)

    def encode(sa: SocketAddress[IpAddress]): Attempt[BitVector] =
      val address = ByteVector(sa.host.toBytes)
      byte.encode(address.length.toInt).flatMap { size =>
        int.encode(sa.port.value).map(port => size ++ address.bits ++ port)
      }

    def decode(bits: BitVector): Attempt[DecodeResult[SocketAddress[IpAddress]]] =
      byte.decode(bits).flatMap { case DecodeResult(size, rest) =>
        if size != 4 && size != 16 then
          Attempt.failure(Err(s"[inet] address size must be 4 or 16, got $size"))
        else
          C.bytes(size).decode(rest).flatMap { case DecodeResult(address, afterAddress) =>
            int.decode(afterAddress).flatMap { case DecodeResult(port, remainder) =>
              (IpAddress.fromBytes(address.toArray), Port.fromInt(port)) match
                case (Some(ip), Some(p)) =>
                  Attempt.successful(DecodeResult(SocketAddress(ip, p), remainder))
                case (None, _) =>
                  Attempt.failure(Err(s"[inet] malformed ${size}-byte address"))
                case (_, None) =>
                  Attempt.failure(Err(s"[inet] port $port is outside 0..65535"))
            }
          }
      }

  /** `[inetaddr]`: one byte with the address size (4 or 16) followed by the address bytes, without
    * a port. Any other size is a decoding error.
    */
  val inetAddr: Codec[IpAddress] = new Codec[IpAddress]:
    def sizeBound: SizeBound = SizeBound.atLeast(40L)

    def encode(ip: IpAddress): Attempt[BitVector] =
      val address = ByteVector(ip.toBytes)
      byte.encode(address.length.toInt).map(_ ++ address.bits)

    def decode(bits: BitVector): Attempt[DecodeResult[IpAddress]] =
      byte.decode(bits).flatMap { case DecodeResult(size, rest) =>
        if size != 4 && size != 16 then
          Attempt.failure(Err(s"[inetaddr] address size must be 4 or 16, got $size"))
        else
          C.bytes(size).decode(rest).flatMap { case DecodeResult(address, remainder) =>
            IpAddress.fromBytes(address.toArray) match
              case Some(ip) => Attempt.successful(DecodeResult(ip, remainder))
              case None     => Attempt.failure(Err(s"[inetaddr] malformed ${size}-byte address"))
          }
      }

  /** `[consistency]`: a `[short]` code, see [[Consistency]]. Unknown codes are a decoding error. */
  val consistency: Codec[Consistency] = short.exmap(
    code =>
      Attempt.fromOption(
        Consistency.fromCode(code),
        Err(s"unknown consistency code 0x${code.toHexString}")
      ),
    c => Attempt.successful(c.code)
  )

  /** `[string map]`: `[short]` n followed by n pairs `<k:[string]><v:[string]>`. */
  val stringMap: Codec[Map[String, String]] =
    shortList(string.flatZip(_ => string)).xmap(_.toMap, _.toList)

  /** `[string multimap]`: `[short]` n followed by n pairs `<k:[string]><v:[string list]>`. */
  val stringMultimap: Codec[Map[String, List[String]]] =
    shortList(string.flatZip(_ => stringList)).xmap(_.toMap, _.toList)

  /** `[bytes map]`: `[short]` n followed by n pairs `<k:[string]><v:[bytes]>`. */
  val bytesMap: Codec[Map[String, Option[ByteVector]]] =
    shortList(string.flatZip(_ => bytes)).xmap(_.toMap, _.toList)

  /** `[short]` n followed by n elements. Building block for the lists above and for later message
    * codecs.
    */
  def shortList[A](element: Codec[A]): Codec[List[A]] = C.listOfN(short, element)

  /** Writes `[int]` n = length of `payload`, then the payload. */
  private def lengthPrefixed(payload: ByteVector): Attempt[BitVector] =
    if payload.length > Int.MaxValue then
      Attempt.failure(Err(s"[bytes] of ${payload.length} bytes exceeds the [int] length limit"))
    else int.encode(payload.length.toInt).map(_ ++ payload.bits)

  /** Reads the `n` raw bytes that follow an already-read length and maps them with `build`. */
  private def body[A](n: Int, rest: BitVector)(build: ByteVector => A): Attempt[DecodeResult[A]] =
    C.bytes(n).decode(rest).map(_.map(build))
