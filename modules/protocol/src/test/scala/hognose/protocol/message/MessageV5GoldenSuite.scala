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

import com.comcast.ip4s.*
import munit.Location
import scodec.Attempt
import scodec.bits.*
import hognose.protocol.{CodecAssertions, Consistency, Value}
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.frame.{Direction, Envelope, Flags, Opcode}
import hognose.protocol.types.DataType

/** Byte-exact v5 message vectors derived by hand from native_protocol_v5.spec §4 and §8, plus the
  * rule that v5-only fields fail to encode in v4. Do not edit to make an implementation pass: if a
  * vector here disagrees with the code, the code is wrong.
  */
class MessageV5GoldenSuite extends munit.FunSuite with CodecAssertions:

  private def bytes(hex: String): ByteVector =
    ByteVector.fromValidHex(hex.filterNot(_.isWhitespace))

  private def assertRequest(request: Request, hex: String)(using Location): Unit =
    assertEquals(Messages.encodeRequest(V5, request), Attempt.successful(bytes(hex)))
    assertEquals(
      Messages.decodeRequest(V5, request.opcode, bytes(hex)),
      Attempt.successful(request)
    )

  private def assertResponse(response: Response, hex: String)(using Location): Unit =
    assertEquals(Messages.encodeResponse(V5, response), Attempt.successful(bytes(hex)))
    assertEquals(
      Messages.decodeResponse(V5, response.opcode, bytes(hex)),
      Attempt.successful(response)
    )

  private def assertError(kind: ErrorKind, hex: String)(using Location): Unit =
    assertResponse(Response.Error(ErrorBody(kind, "")), hex)

  private def encodeFails(version: hognose.protocol.ProtocolVersion, request: Request)(using
      Location
  ): Unit =
    assert(Messages.encodeRequest(version, request).isFailure, s"expected $request to fail")

  private def errorEncodeFails(version: hognose.protocol.ProtocolVersion, kind: ErrorKind)(using
      Location
  ): Unit =
    assert(
      Messages.encodeResponse(version, Response.Error(ErrorBody(kind, ""))).isFailure,
      s"expected $kind to fail"
    )

  // ---- query parameters -------------------------------------------------------------------

  test("query parameters: v5 flags are an [int]"):
    assertGolden(QueryParameters.codec(V5), QueryParameters(Consistency.One), "0001 00000000")
    assertGolden(
      QueryParameters.codec(V5),
      QueryParameters(Consistency.One, skipMetadata = true),
      "0001 00000002"
    )

  test("query parameters: every v5 field, keyspace and now_in_seconds last"):
    assertGolden(
      QueryParameters.codec(V5),
      QueryParameters(
        Consistency.Quorum,
        QueryValues.Positional(List(Value.Present(hex"01"), Value.Null, Value.Unset)),
        pageSize = Some(100),
        pagingState = Some(hex"cafe"),
        serialConsistency = Some(Consistency.LocalSerial),
        defaultTimestamp = Some(1L),
        keyspace = Some("ks"),
        nowInSeconds = Some(7)
      ),
      "0004 000001bd 0003 00000001 01 ffffffff fffffffe 00000064 00000002 cafe 0009 0000000000000001 0002 6b73 00000007"
    )

  test("query parameters: named values in v5"):
    assertGolden(
      QueryParameters.codec(V5),
      QueryParameters(Consistency.One, QueryValues.Named(List("a" -> Value.Present(hex"01")))),
      "0001 00000041 0001 0001 61 00000001 01"
    )

  test("query parameters: undefined v5 flags and names without values are rejected"):
    assertDecodeFails(QueryParameters.codec(V5), "0001 00000200")
    assertDecodeFails(QueryParameters.codec(V5), "0001 00000040")

  test("query parameters: keyspace and now_in_seconds cannot be encoded in v4"):
    assertEncodeFails(
      QueryParameters.codec(V4),
      QueryParameters(Consistency.One, keyspace = Some("ks"))
    )
    assertEncodeFails(
      QueryParameters.codec(V4),
      QueryParameters(Consistency.One, nowInSeconds = Some(7))
    )

  // ---- requests ---------------------------------------------------------------------------

  test("QUERY"):
    assertRequest(
      Request.Query("SELECT * FROM t", QueryParameters(Consistency.One)),
      "0000000f 53454c454354202a2046524f4d2074 0001 00000000"
    )

  test("PREPARE carries [int] flags and an optional keyspace"):
    assertRequest(Request.Prepare("x"), "00000001 78 00000000")
    assertRequest(Request.Prepare("x", Some("ks")), "00000001 78 00000001 0002 6b73")
    assert(Messages.decodeRequest(V5, Opcode.Prepare, bytes("00000001 78 00000002")).isFailure)
    encodeFails(V4, Request.Prepare("x", Some("ks")))
    assertEquals(
      Messages.encodeRequest(V4, Request.Prepare("x")),
      Attempt.successful(bytes("00000001 78"))
    )

  test("EXECUTE carries the result metadata id in v5 only"):
    assertRequest(
      Request.Execute(hex"cafe", Some(hex"beef"), QueryParameters(Consistency.One)),
      "0002 cafe 0002 beef 0001 00000000"
    )
    encodeFails(V5, Request.Execute(hex"cafe", None, QueryParameters(Consistency.One)))
    encodeFails(V4, Request.Execute(hex"cafe", Some(hex"beef"), QueryParameters(Consistency.One)))

  test("BATCH: [int] flags with keyspace and now_in_seconds"):
    assertRequest(
      Request.Batch(
        BatchType.Unlogged,
        List(BatchQuery(BatchStatement.Prepared(hex"cafe"), Nil)),
        Consistency.One,
        keyspace = Some("ks"),
        nowInSeconds = Some(7)
      ),
      "01 0001 01 0002 cafe 0000 0001 00000180 0002 6b73 00000007"
    )
    assertRequest(
      Request.Batch(
        BatchType.Logged,
        Nil,
        Consistency.One,
        serialConsistency = Some(Consistency.Serial),
        defaultTimestamp = Some(5L)
      ),
      "00 0000 0001 00000030 0008 0000000000000005"
    )

  test("BATCH: names flag, low bits and undefined v5 flags are rejected"):
    assert(Messages.decodeRequest(V5, Opcode.Batch, bytes("01 0000 0001 00000040")).isFailure)
    assert(Messages.decodeRequest(V5, Opcode.Batch, bytes("01 0000 0001 00000001")).isFailure)
    assert(Messages.decodeRequest(V5, Opcode.Batch, bytes("01 0000 0001 00000200")).isFailure)
    encodeFails(V4, Request.Batch(BatchType.Logged, Nil, Consistency.One, keyspace = Some("ks")))
    encodeFails(V4, Request.Batch(BatchType.Logged, Nil, Consistency.One, nowInSeconds = Some(7)))

  // ---- results ----------------------------------------------------------------------------

  private val a = ColumnSpec("ks", "t", "a", DataType.Int)

  test("rows metadata: Metadata_changed carries the new id after the paging state"):
    assertGolden(
      RowsMetadata.codec(V5),
      RowsMetadata(1, None, Some(List(a)), Some(hex"beef")),
      "00000009 00000001 0002 beef 0002 6b73 0001 74 0001 61 0009"
    )
    assertGolden(
      RowsMetadata.codec(V5),
      RowsMetadata(1, Some(hex"cafe"), Some(List(a)), Some(hex"beef")),
      "0000000b 00000001 00000002 cafe 0002 beef 0002 6b73 0001 74 0001 61 0009"
    )
    assertGolden(RowsMetadata.codec(V5), RowsMetadata.empty, "00000004 00000000")

  test("rows metadata: Metadata_changed excludes No_metadata and does not exist in v4"):
    assertEncodeFails(RowsMetadata.codec(V5), RowsMetadata(1, None, None, Some(hex"beef")))
    assertDecodeFails(RowsMetadata.codec(V5), "0000000c 00000001 0002 beef")
    assertEncodeFails(
      RowsMetadata.codec(V4),
      RowsMetadata(1, None, Some(List(a)), Some(hex"beef"))
    )
    assertDecodeFails(
      RowsMetadata.codec(V4),
      "00000009 00000001 0002 beef 0002 6b73 0001 74 0001 61 0009"
    )
    assertDecodeFails(RowsMetadata.codec(V5), "00000010 00000000")

  test("RESULT Rows with Metadata_changed"):
    assertResponse(
      Response.Result(
        ResultBody.Rows(
          RowsMetadata(1, None, Some(List(a)), Some(hex"beef")),
          Vector(Vector(Some(hex"00000001")))
        )
      ),
      "00000002 00000009 00000001 0002 beef 0002 6b73 0001 74 0001 61 0009 00000001 00000004 00000001"
    )

  test("RESULT Prepared carries the result metadata id in v5 only"):
    assertResponse(
      Response.Result(
        ResultBody
          .Prepared(hex"cafe", Some(hex"beef"), PreparedMetadata(Nil, Nil), RowsMetadata.empty)
      ),
      "00000004 0002 cafe 0002 beef 00000000 00000000 00000000 00000004 00000000"
    )
    assert(
      Messages
        .encodeResponse(
          V5,
          Response.Result(
            ResultBody.Prepared(hex"cafe", None, PreparedMetadata(Nil, Nil), RowsMetadata.empty)
          )
        )
        .isFailure
    )
    assert(
      Messages
        .encodeResponse(
          V4,
          Response.Result(
            ResultBody
              .Prepared(hex"cafe", Some(hex"beef"), PreparedMetadata(Nil, Nil), RowsMetadata.empty)
          )
        )
        .isFailure
    )

  // ---- errors -----------------------------------------------------------------------------

  test("WriteTimeout: v5 appends contentions for CAS only"):
    assertError(
      ErrorKind.WriteTimeout(Consistency.One, 0, 1, WriteType.Cas, Some(3)),
      "00001100 0000 0001 00000000 00000001 0003 434153 0003"
    )
    assertError(
      ErrorKind.WriteTimeout(Consistency.One, 0, 1, WriteType.Simple),
      "00001100 0000 0001 00000000 00000001 0006 53494d504c45"
    )
    errorEncodeFails(V5, ErrorKind.WriteTimeout(Consistency.One, 0, 1, WriteType.Cas))
    errorEncodeFails(V5, ErrorKind.WriteTimeout(Consistency.One, 0, 1, WriteType.Simple, Some(3)))
    errorEncodeFails(V4, ErrorKind.WriteTimeout(Consistency.One, 0, 1, WriteType.Cas, Some(3)))
    assertEquals(
      Messages.decodeResponse(
        V4,
        Opcode.Error,
        bytes("00001100 0000 0001 00000000 00000001 0003 434153")
      ),
      Attempt.successful(
        Response.Error(ErrorBody(ErrorKind.WriteTimeout(Consistency.One, 0, 1, WriteType.Cas), ""))
      )
    )

  test("ReadFailure: v5 writes a reason map instead of a count"):
    assertError(
      ErrorKind.ReadFailure(
        Consistency.One,
        0,
        1,
        1,
        true,
        Map(ip"127.0.0.1" -> FailureReason.ReadTooManyTombstones)
      ),
      "00001300 0000 0001 00000000 00000001 00000001 04 7f000001 0001 01"
    )
    assertError(
      ErrorKind.ReadFailure(Consistency.One, 0, 1, 0, false),
      "00001300 0000 0001 00000000 00000001 00000000 00"
    )
    errorEncodeFails(V5, ErrorKind.ReadFailure(Consistency.One, 0, 1, 2, true))
    errorEncodeFails(
      V4,
      ErrorKind.ReadFailure(
        Consistency.One,
        0,
        1,
        1,
        true,
        Map(ip"127.0.0.1" -> FailureReason.Timeout)
      )
    )

  test("WriteFailure: v5 reason map precedes the write type; unknown reasons are kept"):
    assertError(
      ErrorKind.WriteFailure(
        Consistency.One,
        0,
        1,
        1,
        WriteType.Simple,
        Map(ip"::1" -> FailureReason.Other(0x01f7))
      ),
      "00001500 0000 0001 00000000 00000001 00000001 10 00000000000000000000000000000001 01f7 0006 53494d504c45"
    )
    assert(
      Messages
        .decodeResponse(
          V5,
          Opcode.Error,
          bytes(
            "00001500 0000 0001 00000000 00000001 00000001 05 7f00000100 0001 0006 53494d504c45"
          )
        )
        .isFailure
    )

  test("failure reason codes"):
    val listed = List(
      FailureReason.Unknown               -> 0x0000,
      FailureReason.ReadTooManyTombstones -> 0x0001,
      FailureReason.Timeout               -> 0x0002,
      FailureReason.IncompatibleSchema    -> 0x0003,
      FailureReason.ReadSize              -> 0x0004,
      FailureReason.NodeDown              -> 0x0005,
      FailureReason.IndexNotAvailable     -> 0x0006,
      FailureReason.ReadTooManyIndexes    -> 0x0007
    )
    for (reason, code) <- listed do
      assertEquals(FailureReason.code(reason), code)
      assertEquals(FailureReason.fromCode(code), reason)
    assertEquals(FailureReason.fromCode(0x01f7), FailureReason.Other(0x01f7))
    errorEncodeFails(
      V5,
      ErrorKind.ReadFailure(
        Consistency.One,
        0,
        1,
        1,
        true,
        Map(ip"127.0.0.1" -> FailureReason.Other(0x0002))
      )
    )

  test("CDC_WRITE_FAILURE and CAS_WRITE_UNKNOWN"):
    assertError(ErrorKind.CdcWriteFailure, "00001600 0000")
    assertError(
      ErrorKind.CasWriteUnknown(Consistency.Serial, 1, 2),
      "00001700 0000 0008 00000001 00000002"
    )
    assert(
      Messages
        .encodeResponse(
          V5,
          Response.Error(ErrorBody(ErrorKind.Unknown(0x1700, ByteVector.empty), ""))
        )
        .isFailure
    )

  // ---- whole frames -----------------------------------------------------------------------

  test("envelopes carry the version they were encoded with"):
    assertEquals(
      Messages.requestEnvelope(V5, 1, Request.Options),
      Attempt.successful(
        Envelope(V5, Direction.Request, Flags.empty, 1, Opcode.Options, ByteVector.empty)
      )
    )
    val prepared = Envelope(
      V5,
      Direction.Response,
      Flags.empty,
      1,
      Opcode.Result,
      bytes("00000004 0002 cafe 0002 beef 00000000 00000000 00000000 00000004 00000000")
    )
    assertEquals(
      Messages.decodeResponseEnvelope(prepared).map(_.message),
      Attempt.successful(
        Response.Result(
          ResultBody.Prepared(
            hex"cafe",
            Some(hex"beef"),
            PreparedMetadata(Nil, Nil),
            RowsMetadata.empty
          )
        )
      )
    )
    // The same bytes are not a valid v4 Prepared result: v4 reads beef as the metadata flags.
    assert(Messages.decodeResponseEnvelope(prepared.copy(version = V4)).isFailure)
