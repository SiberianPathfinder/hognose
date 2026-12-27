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

import scodec.{Attempt, Err}
import scodec.bits.ByteVector
import hognose.protocol.ProtocolVersion

/** Assembles envelopes from frame bodies and back, handling flags. Message bodies stay raw bytes
  * here; typed messages are encoded on top of this layer.
  *
  * Envelope compression only exists in v4 and is a separate step, [[compressEnvelope]] and
  * [[decompressEnvelope]]. In v5 the Compression flag is deprecated: compression, when negotiated,
  * applies to whole segments instead, and a v5 envelope's Compression flag is ignored.
  */
object Frame:

  /** Builds an envelope.
    *
    * @param tracing
    *   for requests: sets the Tracing flag to ask the server to trace this query. Ignored for
    *   responses, where the flag follows `body.tracingId`.
    */
  def encode(
      version: ProtocolVersion,
      direction: Direction,
      stream: Short,
      opcode: Opcode,
      body: FrameBody[ByteVector],
      tracing: Boolean = false
  ): Attempt[Envelope] =
    FrameBody.encode(direction, body).map { case (flags, bytes) =>
      val withTracing =
        if direction == Direction.Request && tracing then flags | Flags.Tracing else flags
      Envelope(version, direction, withTracing, stream, opcode, bytes)
    }

  /** Splits the prefixes off the body. Fails for a v4 envelope that is still compressed. */
  def decode(envelope: Envelope): Attempt[FrameBody[ByteVector]] =
    if envelope.version == ProtocolVersion.V4 && envelope.flags.has(Flags.Compression) then
      Attempt.failure(Err("the frame is still compressed"))
    else FrameBody.decode(envelope.direction, envelope.flags, envelope.body)

  /** Compresses the body of a finished v4 envelope and sets its Compression flag, for a transport
    * that compresses below the message layer. STARTUP and OPTIONS, envelopes already compressed,
    * and v5 envelopes (whose segments are compressed instead) are returned unchanged.
    */
  def compressEnvelope(envelope: Envelope, compressor: Compressor): Attempt[Envelope] =
    if envelope.version != ProtocolVersion.V4 || !compressible(envelope.opcode) ||
      envelope.flags.has(Flags.Compression)
    then Attempt.successful(envelope)
    else
      compressor.compress(envelope.body).map { compressed =>
        envelope.copy(flags = envelope.flags | Flags.Compression, body = compressed)
      }

  /** Decompresses the body of a v4 envelope with the Compression flag and clears the flag; any
    * other envelope is returned unchanged. A body that would decompress to more than `maxLength`
    * bytes fails.
    */
  def decompressEnvelope(
      envelope: Envelope,
      compressor: Compressor,
      maxLength: Int = Int.MaxValue
  ): Attempt[Envelope] =
    if envelope.version != ProtocolVersion.V4 || !envelope.flags.has(Flags.Compression) then
      Attempt.successful(envelope)
    else
      compressor.decompress(envelope.body, maxLength).map { plain =>
        envelope.copy(flags = envelope.flags.without(Flags.Compression), body = plain)
      }

  /** STARTUP and OPTIONS are sent before compression is negotiated, so they are never compressed.
    */
  private def compressible(opcode: Opcode): Boolean =
    opcode != Opcode.Startup && opcode != Opcode.Options
