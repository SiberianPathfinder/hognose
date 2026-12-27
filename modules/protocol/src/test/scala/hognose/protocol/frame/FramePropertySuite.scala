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

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll
import scodec.{Attempt, Codec}
import scodec.bits.ByteVector
import hognose.protocol.Generators.*

/** Roundtrip and rejection properties for frame headers, envelopes and frame bodies (spec §2, §5).
  */
class FramePropertySuite extends ScalaCheckSuite:

  private val envelopeCodec: Codec[Envelope] = Envelope.codec()

  /** `decode(encode(a))` gives back `a` and consumes every bit. */
  private def roundtrips[A](codec: Codec[A])(a: A): Boolean =
    codec
      .encode(a)
      .flatMap(codec.decode)
      .toOption
      .exists(result => result.value == a && result.remainder.isEmpty)

  /** A request body: no tracing id and no warnings are allowed in requests. */
  private val requestBody = frameBody.map(_.copy(tracingId = None, warnings = Nil))

  property("frame header roundtrips")(forAll(frameHeader)(roundtrips(FrameHeader.codec)))

  property("frame header bytes are those of its codec"):
    forAll(frameHeader) { header =>
      FrameHeader.codec.encode(header).toOption.map(_.bytes) == Some(FrameHeader.bytes(header))
    }

  property("envelope roundtrips")(forAll(envelope)(roundtrips(envelopeCodec)))

  property("response bodies come back unchanged, with any prefixes"):
    forAll(anyVersion, opcode, frameBody) { (version, op, body) =>
      Frame
        .encode(version, Direction.Response, 1, op, body)
        .flatMap(Frame.decode) == Attempt.successful(body)
    }

  property("request bodies without tracing id or warnings come back unchanged"):
    forAll(anyVersion, opcode, requestBody, Gen.oneOf(true, false)) {
      (version, op, body, tracing) =>
        Frame
          .encode(version, Direction.Request, 1, op, body, tracing = tracing)
          .flatMap(Frame.decode) == Attempt.successful(body)
    }

  property("compressing an envelope and decompressing it gives it back, in either version"):
    forAll(anyVersion, opcode, frameBody) { (version, op, body) =>
      val envelope = Frame.encode(version, Direction.Response, 1, op, body)
      envelope
        .flatMap(Frame.compressEnvelope(_, NotCompressor))
        .flatMap(Frame.decompressEnvelope(_, NotCompressor)) == envelope
    }

  property("request tracing sets the Tracing flag"):
    forAll(anyVersion, opcode, requestBody) { (version, op, body) =>
      Frame
        .encode(version, Direction.Request, 1, op, body, tracing = true)
        .map(_.flags.has(Flags.Tracing)) == Attempt.successful(true)
    }

  property("encoding a request with a tracing id always fails"):
    forAll(anyVersion, opcode, frameBody, uuid, Gen.oneOf(true, false)) {
      (version, op, body, id, tracing) =>
        Frame
          .encode(
            version,
            Direction.Request,
            1,
            op,
            body.copy(tracingId = Some(id)),
            tracing = tracing
          )
          .isFailure
    }

  property("encoding a request with warnings always fails"):
    forAll(anyVersion, opcode, frameBody, Gen.nonEmptyListOf(utf8String), Gen.oneOf(true, false)) {
      (version, op, body, warnings, tracing) =>
        Frame
          .encode(
            version,
            Direction.Request,
            1,
            op,
            body.copy(warnings = warnings),
            tracing = tracing
          )
          .isFailure
    }
