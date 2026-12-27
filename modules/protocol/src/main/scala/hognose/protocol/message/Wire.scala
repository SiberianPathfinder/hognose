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

import scodec.{Attempt, Codec, DecodeResult, Err, SizeBound}
import scodec.bits.{BitVector, ByteVector}
import hognose.protocol.ProtocolVersion
import hognose.protocol.notation.Notation

/** Small helpers shared by the message codecs. */
private[message] object Wire:

  /** `flag` when `present`, otherwise 0. */
  def when(present: Boolean, flag: Int): Int = if present then flag else 0

  /** Encodes `value` when defined, otherwise writes nothing. */
  def optional[A](value: Option[A], codec: Codec[A]): Attempt[BitVector] =
    value.fold(Attempt.successful(BitVector.empty))(codec.encode)

  /** Decodes with `codec` only when `present`. */
  def optionalWhen[A](
      present: Boolean,
      codec: Codec[A],
      bits: BitVector
  ): Attempt[DecodeResult[Option[A]]] =
    if present then codec.decode(bits).map(_.map(Some(_)))
    else Attempt.successful(DecodeResult(None, bits))

  /** Concatenates encoded parts, failing on the first failure. */
  def concat(parts: Attempt[BitVector]*): Attempt[BitVector] = concatAll(parts.toList)

  def concatAll(parts: List[Attempt[BitVector]]): Attempt[BitVector] =
    parts.foldLeft(Attempt.successful(BitVector.empty)) { (acc, part) =>
      acc.flatMap(bits => part.map(bits ++ _))
    }

  /** Decodes exactly `n` values in sequence without recursion, so large counts are stack-safe. */
  def decodeN[A](n: Int, bits: BitVector)(
      decodeOne: BitVector => Attempt[DecodeResult[A]]
  ): Attempt[DecodeResult[Vector[A]]] =
    val builder = Vector.newBuilder[A]
    builder.sizeHint(math.min(n, 4096))
    @annotation.tailrec
    def loop(i: Int, rest: BitVector): Attempt[DecodeResult[Vector[A]]] =
      if i >= n then Attempt.successful(DecodeResult(builder.result(), rest))
      else
        decodeOne(rest) match
          case Attempt.Successful(DecodeResult(a, next)) =>
            builder += a
            loop(i + 1, next)
          case failure: Attempt.Failure => failure
    loop(0, bits)

  /** Fails when bits that a flag word does not define are set. */
  def checkFlags(flags: Int, known: Int, what: String): Attempt[Unit] =
    if (flags & ~known) != 0 then
      Attempt.failure(Err(f"$what flags 0x$flags%x contain undefined bits 0x${flags & ~known}%x"))
    else Attempt.successful(())

  /** A non-negative `[int]` count. */
  def count(what: String): Codec[Int] = Notation.int.exmap(
    n =>
      if n < 0 then Attempt.failure(Err(s"$what count $n is negative")) else Attempt.successful(n),
    n =>
      if n < 0 then Attempt.failure(Err(s"$what count $n is negative")) else Attempt.successful(n)
  )

  /** `[bytes]` that must not be null. */
  def nonNullBytes(what: String): Codec[ByteVector] = Notation.bytes.exmap(
    opt => Attempt.fromOption(opt, Err(s"$what is null")),
    bytes => Attempt.successful(Some(bytes))
  )

  /** Fails with `what` when `defined` and `version` is v4: a field that only v5 has. */
  def requireV5(
      version: ProtocolVersion,
      what: String,
      defined: Boolean
  ): Attempt[Unit] =
    if version == ProtocolVersion.V4 && defined then
      Attempt.failure(Err(s"$what requires protocol v5"))
    else Attempt.successful(())

  /** A field that protocol v5 requires and v4 does not have. In v5 `None` fails to encode and the
    * value is coded with `codec`; in v4 `Some` fails to encode and nothing is read or written.
    */
  def v5Required[A](
      version: ProtocolVersion,
      what: String,
      codec: Codec[A]
  ): Codec[Option[A]] =
    new Codec[Option[A]]:
      def sizeBound: SizeBound = version match
        case ProtocolVersion.V4 => SizeBound.exact(0L)
        case ProtocolVersion.V5 => codec.sizeBound

      def encode(value: Option[A]): Attempt[BitVector] = (version, value) match
        case (ProtocolVersion.V4, None)    => Attempt.successful(BitVector.empty)
        case (ProtocolVersion.V4, Some(_)) => Attempt.failure(Err(s"$what requires protocol v5"))
        case (ProtocolVersion.V5, Some(a)) => codec.encode(a)
        case (ProtocolVersion.V5, None)    =>
          Attempt.failure(Err(s"$what is required in protocol v5 but is missing"))

      def decode(bits: BitVector): Attempt[DecodeResult[Option[A]]] = version match
        case ProtocolVersion.V4 => Attempt.successful(DecodeResult(None, bits))
        case ProtocolVersion.V5 => codec.decode(bits).map(_.map(Some(_)))
