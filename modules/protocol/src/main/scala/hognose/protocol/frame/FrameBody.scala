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

import scodec.{Attempt, Codec, DecodeResult, Err}
import scodec.bits.{BitVector, ByteVector}
import hognose.protocol.notation.Notation

import java.util.UUID

/** A decompressed frame body: the optional flag-driven prefixes followed by the message.
  *
  * On the wire the prefixes come in this order, each only when its flag is set (spec §2.2):
  * `[tracing id: uuid][warnings: string list][custom payload: bytes map]<message>`.
  *
  * `tracingId` and `warnings` only exist in responses. In a request the Tracing flag asks the
  * server to trace the query and carries no id; see [[Frame.encode]].
  */
final case class FrameBody[+M](
    tracingId: Option[UUID],
    warnings: List[String],
    customPayload: Map[String, Option[ByteVector]],
    message: M
)

object FrameBody:
  def apply[M](message: M): FrameBody[M] = FrameBody(None, Nil, Map.empty, message)

  /** Writes the prefixes and the raw message, returning the bytes and the flags they imply:
    *   - Tracing when `tracingId` is defined,
    *   - Warning when `warnings` is non-empty,
    *   - CustomPayload when `customPayload` is non-empty.
    *
    * Fails for a [[Direction.Request]] body with a tracing id or warnings.
    */
  def encode(direction: Direction, body: FrameBody[ByteVector]): Attempt[(Flags, ByteVector)] =
    if direction == Direction.Request && (body.tracingId.isDefined || body.warnings.nonEmpty) then
      Attempt.failure(Err("a request cannot carry a tracing id or warnings, only responses do"))
    else if body.tracingId.isEmpty && body.warnings.isEmpty && body.customPayload.isEmpty then
      Attempt.successful((Flags.empty, body.message))
    else
      val tracingFlag = when(body.tracingId.isDefined, Flags.Tracing)
      val warningFlag = when(body.warnings.nonEmpty, Flags.Warning)
      val payloadFlag = when(body.customPayload.nonEmpty, Flags.CustomPayload)
      val flags       = (tracingFlag | warningFlag) | payloadFlag
      for
        tracing  <- encodeOptional(body.tracingId, Notation.uuid)
        warnings <- encodeOptional(
          Option.when(body.warnings.nonEmpty)(body.warnings),
          Notation.stringList
        )
        custom <- encodeOptional(
          Option.when(body.customPayload.nonEmpty)(body.customPayload),
          Notation.bytesMap
        )
      yield (flags, (tracing ++ warnings ++ custom ++ body.message.bits).bytes)

  /** Reads the prefixes selected by `flags` and keeps everything after them as the raw message. The
    * tracing id and warnings are read only for [[Direction.Response]]. Compression must already be
    * undone.
    */
  def decode(
      direction: Direction,
      flags: Flags,
      bytes: ByteVector
  ): Attempt[FrameBody[ByteVector]] =
    val response = direction == Direction.Response
    for
      tracing  <- decodeOptional(response && flags.has(Flags.Tracing), Notation.uuid, bytes.bits)
      warnings <- decodeOptional(
        response && flags.has(Flags.Warning),
        Notation.stringList,
        tracing.remainder
      )
      custom <- decodeOptional(
        flags.has(Flags.CustomPayload),
        Notation.bytesMap,
        warnings.remainder
      )
    yield FrameBody(
      tracing.value,
      warnings.value.getOrElse(Nil),
      custom.value.getOrElse(Map.empty),
      custom.remainder.bytes
    )

  /** The flag bit when `present`, nothing otherwise. */
  private def when(present: Boolean, flag: Flags): Flags =
    if present then flag else Flags.empty

  /** Writes the prefix with `codec` when there is a value, nothing otherwise. */
  private def encodeOptional[A](value: Option[A], codec: Codec[A]): Attempt[BitVector] =
    value.fold(Attempt.successful(BitVector.empty))(codec.encode)

  /** Reads a prefix with `codec` when `present`, leaving the input untouched otherwise. */
  private def decodeOptional[A](
      present: Boolean,
      codec: Codec[A],
      input: BitVector
  ): Attempt[DecodeResult[Option[A]]] =
    if present then codec.decode(input).map(_.map(Some(_)))
    else Attempt.successful(DecodeResult(None, input))
