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

import scodec.Attempt
import scodec.bits.*
import hognose.protocol.CodecAssertions
import hognose.protocol.ProtocolVersion.{V4, V5}

import java.util.UUID

/** Byte-exact vectors derived by hand from native_protocol_v4.spec and v5.spec §2 and §5. Do not
  * edit to make an implementation pass: if a vector here disagrees with the code, the code is
  * wrong.
  */
class FrameGoldenSuite extends munit.FunSuite with CodecAssertions:
  import Direction.*

  private val traceId = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")

  /** Bitwise NOT of every byte: a reversible stand-in for lz4 that makes compression visible. */
  private object NotCompressor extends Compressor:
    val name                                             = "not"
    def compress(bytes: ByteVector): Attempt[ByteVector] = Attempt.successful(bytes.not)
    def decompress(bytes: ByteVector, maxLength: Int): Attempt[ByteVector] =
      Attempt.successful(bytes.not)

  private def bytes(hex: String): ByteVector =
    ByteVector.fromValidHex(hex.filterNot(_.isWhitespace))

  test("header: OPTIONS request"):
    assertGolden(
      FrameHeader.codec,
      FrameHeader(V4, Request, Flags.empty, 1, Opcode.Options, 0),
      "04 00 0001 05 00000000"
    )

  test("header: READY response"):
    assertGolden(
      FrameHeader.codec,
      FrameHeader(V4, Response, Flags.empty, 1, Opcode.Ready, 0),
      "84 00 0001 02 00000000"
    )

  test("header: EVENT uses stream -1"):
    assertGolden(
      FrameHeader.codec,
      FrameHeader(V4, Response, Flags.empty, -1, Opcode.Event, 16),
      "84 00 ffff 0c 00000010"
    )

  test("header: unknown flag bits are kept, not rejected"):
    assertGolden(
      FrameHeader.codec,
      FrameHeader(V4, Response, Flags.fromByte(0xf0), 0, Opcode.Ready, 0),
      "84 f0 0000 02 00000000"
    )

  test("header: other protocol versions, unknown opcodes and negative lengths are rejected"):
    assertDecodeFails(FrameHeader.codec, "03 00 0000 05 00000000")
    assertDecodeFails(FrameHeader.codec, "06 00 0000 05 00000000")
    assertDecodeFails(FrameHeader.codec, "83 00 0000 02 00000000")
    assertDecodeFails(FrameHeader.codec, "84 00 0000 04 00000000")
    assertDecodeFails(FrameHeader.codec, "84 00 0000 11 00000000")
    assertDecodeFails(FrameHeader.codec, "84 00 0000 02 ffffffff")

  test("header: v5 uses version bytes 05 and 85, and keeps the beta flag"):
    assertGolden(
      FrameHeader.codec,
      FrameHeader(V5, Request, Flags.empty, 1, Opcode.Options, 0),
      "05 00 0001 05 00000000"
    )
    assertGolden(
      FrameHeader.codec,
      FrameHeader(V5, Response, Flags.Beta, 1, Opcode.Ready, 0),
      "85 10 0001 02 00000000"
    )

  test("header: wrong version error names the version received"):
    FrameHeader.codec.decode(bytes("86 00 0000 02 00000000").bits) match
      case Attempt.Failure(err) => assert(err.message.contains("6"), err.message)
      case other                => fail(s"expected failure, got $other")

  test("envelope: STARTUP {CQL_VERSION: 3.0.0}"):
    assertGolden(
      Envelope.codec(),
      Envelope(
        V4,
        Request,
        Flags.empty,
        0,
        Opcode.Startup,
        bytes("0001 000b 43514c5f56455253494f4e 0005 332e302e30")
      ),
      "04 00 0000 01 00000016 0001 000b 43514c5f56455253494f4e 0005 332e302e30"
    )

  test("envelope: truncated body and oversized body are rejected"):
    assertDecodeFails(Envelope.codec(), "04 00 0000 01 00000016 0001")
    assertDecodeFails(Envelope.codec(maxBodySize = 4), "04 00 0000 07 00000005 0102030405")
    assertEncodeFails(
      Envelope.codec(maxBodySize = 4),
      Envelope(V4, Request, Flags.empty, 0, Opcode.Query, hex"0102030405")
    )

  private val allPrefixes =
    "00112233445566778899aabbccddeeff 0001 0001 77 0001 0001 6b 00000001 01 cafe"

  private val allPrefixesBody =
    FrameBody(Some(traceId), List("w"), Map("k" -> Some(hex"01")), hex"cafe")

  test("body: response prefixes come as tracing id, warnings, custom payload"):
    assertEquals(
      FrameBody.decode(Response, Flags.fromByte(0x0e), bytes(allPrefixes)),
      Attempt.successful(allPrefixesBody)
    )
    assertEquals(
      FrameBody.encode(Response, allPrefixesBody),
      Attempt.successful((Flags.fromByte(0x0e), bytes(allPrefixes)))
    )

  test("body: response with the tracing flag but no room for the id is rejected"):
    assert(FrameBody.decode(Response, Flags.Tracing, hex"0011").isFailure)

  test("body: requests cannot carry a tracing id or warnings"):
    assert(FrameBody.encode(Request, FrameBody(Some(traceId), Nil, Map.empty, hex"aa")).isFailure)
    assert(FrameBody.encode(Request, FrameBody(None, List("w"), Map.empty, hex"aa")).isFailure)

  test("frame: request tracing sets the flag without writing an id"):
    val envelope = Frame.encode(V4, Request, 7, Opcode.Query, FrameBody(hex"aa"), tracing = true)
    assertEquals(
      envelope,
      Attempt.successful(Envelope(V4, Request, Flags.Tracing, 7, Opcode.Query, hex"aa"))
    )
    assertEquals(envelope.flatMap(Frame.decode(_)), Attempt.successful(FrameBody(hex"aa")))

  test("frame: request custom payload precedes the message"):
    assertEquals(
      Frame.encode(
        V4,
        Request,
        1,
        Opcode.Query,
        FrameBody(None, Nil, Map("k" -> Some(hex"01")), hex"aa")
      ),
      Attempt.successful(
        Envelope(
          V4,
          Request,
          Flags.CustomPayload,
          1,
          Opcode.Query,
          bytes("0001 0001 6b 00000001 01 aa")
        )
      )
    )

  test("frame: compression covers the prefixes and sets the flag"):
    val body     = FrameBody(None, List("w"), Map.empty, hex"0001")
    val envelope =
      Frame
        .encode(V4, Response, 1, Opcode.Result, body)
        .flatMap(Frame.compressEnvelope(_, NotCompressor))
    assertEquals(
      envelope,
      Attempt.successful(
        Envelope(V4, Response, Flags.fromByte(0x09), 1, Opcode.Result, bytes("fffe fffe 88 fffe"))
      )
    )
    assertEquals(
      envelope.flatMap(Frame.decompressEnvelope(_, NotCompressor)).flatMap(Frame.decode),
      Attempt.successful(body)
    )

  test("frame: STARTUP and OPTIONS are never compressed"):
    for opcode <- List(Opcode.Startup, Opcode.Options) do
      assertEquals(
        Frame
          .encode(V4, Request, 0, opcode, FrameBody(hex"0000"))
          .flatMap(Frame.compressEnvelope(_, NotCompressor)),
        Attempt.successful(Envelope(V4, Request, Flags.empty, 0, opcode, hex"0000"))
      )

  test("frame: a frame that is still compressed is rejected"):
    assert(
      Frame.decode(Envelope(V4, Response, Flags.Compression, 1, Opcode.Result, hex"fffe")).isFailure
    )

  test("frame: v5 envelopes carry no compression: they are left as they are, the flag is ignored"):
    assertEquals(
      Frame
        .encode(V5, Request, 1, Opcode.Query, FrameBody(hex"aa"))
        .flatMap(Frame.compressEnvelope(_, NotCompressor)),
      Attempt.successful(Envelope(V5, Request, Flags.empty, 1, Opcode.Query, hex"aa"))
    )
    val flagged = Envelope(V5, Response, Flags.Compression, 1, Opcode.Result, hex"00000001")
    assertEquals(Frame.decode(flagged), Attempt.successful(FrameBody(hex"00000001")))
    assertEquals(Frame.decompressEnvelope(flagged, NotCompressor), Attempt.successful(flagged))

  test("envelope: v5 header and body"):
    assertGolden(
      Envelope.codec(),
      Envelope(V5, Response, Flags.empty, 3, Opcode.Result, hex"00000001"),
      "85 00 0003 08 00000004 00000001"
    )
