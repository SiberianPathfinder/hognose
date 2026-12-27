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
import hognose.protocol.ProtocolVersion.V4
import hognose.protocol.frame.{Direction, Envelope, FrameBody, Flags, Opcode}
import hognose.protocol.types.DataType

/** Byte-exact v4 message vectors derived by hand from native_protocol_v4.spec §4 and §9. Do not
  * edit to make an implementation pass: if a vector here disagrees with the code, the code is
  * wrong.
  */
class MessageGoldenSuite extends munit.FunSuite with CodecAssertions:

  private def bytes(hex: String): ByteVector =
    ByteVector.fromValidHex(hex.filterNot(_.isWhitespace))

  private def assertRequest(request: Request, hex: String)(using Location): Unit =
    assertEquals(Messages.encodeRequest(V4, request), Attempt.successful(bytes(hex)))
    assertEquals(
      Messages.decodeRequest(V4, request.opcode, bytes(hex)),
      Attempt.successful(request)
    )

  private def assertResponse(response: Response, hex: String)(using Location): Unit =
    assertEquals(Messages.encodeResponse(V4, response), Attempt.successful(bytes(hex)))
    assertEquals(
      Messages.decodeResponse(V4, response.opcode, bytes(hex)),
      Attempt.successful(response)
    )

  private def assertError(kind: ErrorKind, message: String, hex: String)(using Location): Unit =
    assertResponse(Response.Error(ErrorBody(kind, message)), hex)

  // ---- query parameters -------------------------------------------------------------------

  test("query parameters: no flags"):
    assertGolden(QueryParameters.codec(V4), QueryParameters(Consistency.One), "0001 00")

  test("query parameters: every optional field, in spec order"):
    assertGolden(
      QueryParameters.codec(V4),
      QueryParameters(
        Consistency.Quorum,
        QueryValues.Positional(List(Value.Present(hex"01"), Value.Null, Value.Unset)),
        pageSize = Some(100),
        pagingState = Some(hex"cafe"),
        serialConsistency = Some(Consistency.LocalSerial),
        defaultTimestamp = Some(1L)
      ),
      "0004 3d 0003 00000001 01 ffffffff fffffffe 00000064 00000002 cafe 0009 0000000000000001"
    )

  test("query parameters: skip metadata"):
    assertGolden(
      QueryParameters.codec(V4),
      QueryParameters(Consistency.One, skipMetadata = true),
      "0001 02"
    )

  test("query parameters: named values set 0x41"):
    assertGolden(
      QueryParameters.codec(V4),
      QueryParameters(Consistency.One, QueryValues.Named(List("a" -> Value.Present(hex"01")))),
      "0001 41 0001 0001 61 00000001 01"
    )
    assertGolden(
      QueryParameters.codec(V4),
      QueryParameters(Consistency.One, QueryValues.Named(Nil)),
      "0001 41 0000"
    )

  test("query parameters: undefined flags and names without values are rejected"):
    assertDecodeFails(QueryParameters.codec(V4), "0001 80")
    assertDecodeFails(QueryParameters.codec(V4), "0001 40")
    assertDecodeFails(QueryParameters.codec(V4), "0001 08 ffffffff")

  // ---- requests ---------------------------------------------------------------------------

  test("STARTUP"):
    assertRequest(
      Request.Startup(Request.DefaultStartupOptions),
      "0001 000b 43514c5f56455253494f4e 0005 332e302e30"
    )

  test("OPTIONS has an empty body"):
    assertRequest(Request.Options, "")

  test("AUTH_RESPONSE with a SASL PLAIN token"):
    assertEquals(
      Request.plainAuth("user", "pass"),
      Attempt.successful(Request.AuthResponse(Some(hex"00757365720070617373")))
    )
    assertRequest(
      Request.AuthResponse(Some(hex"00757365720070617373")),
      "0000000a 00 75736572 00 70617373"
    )
    assert(Request.plainAuth("user", "\ud800").isFailure)

  test("QUERY"):
    assertRequest(
      Request.Query("SELECT * FROM t", QueryParameters(Consistency.One)),
      "0000000f 53454c454354202a2046524f4d2074 0001 00"
    )

  test("PREPARE"):
    assertRequest(Request.Prepare("x"), "00000001 78")

  test("EXECUTE"):
    assertRequest(
      Request.Execute(hex"cafe", None, QueryParameters(Consistency.One)),
      "0002 cafe 0001 00"
    )

  test("BATCH: statement and prepared queries, default timestamp"):
    assertRequest(
      Request.Batch(
        BatchType.Logged,
        List(
          BatchQuery(BatchStatement.Text("INSERT"), List(Value.Present(hex"01"))),
          BatchQuery(BatchStatement.Prepared(hex"cafe"), Nil)
        ),
        Consistency.One,
        defaultTimestamp = Some(5L)
      ),
      "00 0002 00 00000006 494e53455254 0001 00000001 01 01 0002 cafe 0000 0001 20 0000000000000005"
    )

  test("BATCH: undefined or unsupported flags are rejected"):
    assert(Messages.decodeRequest(V4, Opcode.Batch, bytes("01 0000 0001 01")).isFailure)
    assert(Messages.decodeRequest(V4, Opcode.Batch, bytes("01 0000 0001 40")).isFailure)
    assert(Messages.decodeRequest(V4, Opcode.Batch, bytes("03 0000 0001 00")).isFailure)

  test("REGISTER"):
    assertRequest(
      Request.Register(List(EventType.SchemaChange, EventType.StatusChange)),
      "0002 000d 534348454d415f4348414e4745 000d 5354415455535f4348414e4745"
    )

  test("a response opcode is not a request"):
    assert(Messages.decodeRequest(V4, Opcode.Ready, ByteVector.empty).isFailure)

  // ---- simple responses -------------------------------------------------------------------

  test("READY, AUTHENTICATE, SUPPORTED, AUTH_CHALLENGE, AUTH_SUCCESS"):
    assertResponse(Response.Ready, "")
    assertResponse(Response.Authenticate("X"), "0001 58")
    assertResponse(
      Response.Supported(Map("COMPRESSION" -> List("lz4", "snappy"))),
      "0001 000b 434f4d5052455353494f4e 0002 0003 6c7a34 0006 736e61707079"
    )
    assertResponse(Response.AuthChallenge(Some(hex"aa")), "00000001 aa")
    assertResponse(Response.AuthSuccess(None), "ffffffff")

  test("a request opcode is not a response"):
    assert(Messages.decodeResponse(V4, Opcode.Query, ByteVector.empty).isFailure)

  test("bytes left after a message are rejected"):
    assert(Messages.decodeResponse(V4, Opcode.Ready, hex"00").isFailure)
    assert(Messages.decodeResponse(V4, Opcode.Result, hex"00000001 00").isFailure)

  // ---- errors -----------------------------------------------------------------------------

  test("errors without details"):
    assertError(ErrorKind.SyntaxError, "bad", "00002000 0003 626164")
    assertError(ErrorKind.ServerError, "", "00000000 0000")
    assertError(ErrorKind.Overloaded, "", "00001001 0000")

  test("Unavailable"):
    assertError(
      ErrorKind.Unavailable(Consistency.Quorum, 3, 1),
      "bad",
      "00001000 0003 626164 0004 00000003 00000001"
    )

  test("WriteTimeout and WriteFailure carry a write type name"):
    assertError(
      ErrorKind.WriteTimeout(Consistency.One, 0, 1, WriteType.Simple),
      "",
      "00001100 0000 0001 00000000 00000001 0006 53494d504c45"
    )
    assertError(
      ErrorKind.WriteFailure(Consistency.One, 0, 1, 1, WriteType.Cas),
      "",
      "00001500 0000 0001 00000000 00000001 00000001 0003 434153"
    )
    assertError(
      ErrorKind.WriteTimeout(Consistency.One, 0, 1, WriteType.Other("FOO")),
      "",
      "00001100 0000 0001 00000000 00000001 0003 464f4f"
    )

  test("ReadTimeout and ReadFailure carry data_present"):
    assertError(
      ErrorKind.ReadTimeout(Consistency.LocalQuorum, 1, 2, false),
      "",
      "00001200 0000 0006 00000001 00000002 00"
    )
    assertError(
      ErrorKind.ReadFailure(Consistency.One, 0, 1, 1, true),
      "",
      "00001300 0000 0001 00000000 00000001 00000001 01"
    )

  test("FunctionFailure, AlreadyExists, Unprepared"):
    assertError(
      ErrorKind.FunctionFailure("ks", "f", List("int")),
      "",
      "00001400 0000 0002 6b73 0001 66 0001 0003 696e74"
    )
    assertError(ErrorKind.AlreadyExists("ks", ""), "", "00002400 0000 0002 6b73 0000")
    assertError(ErrorKind.Unprepared(hex"cafe"), "", "00002500 0000 0002 cafe")

  test("unknown error codes keep their details"):
    assertError(ErrorKind.Unknown(0x1800, hex"abcd"), "", "00001800 0000 abcd")
    assert(
      Messages
        .encodeResponse(
          V4,
          Response.Error(ErrorBody(ErrorKind.Unknown(0x2000, ByteVector.empty), ""))
        )
        .isFailure
    )

  // ---- results ----------------------------------------------------------------------------

  private val a = ColumnSpec("ks", "t", "a", DataType.Int)
  private val b = ColumnSpec("ks", "t", "b", DataType.Varchar)

  test("RESULT Void and SetKeyspace"):
    assertResponse(Response.Result(ResultBody.Void), "00000001")
    assertResponse(Response.Result(ResultBody.SetKeyspace("ks")), "00000003 0002 6b73")

  test("RESULT Rows with a global table spec"):
    assertResponse(
      Response.Result(
        ResultBody.Rows(
          RowsMetadata(2, None, Some(List(a, b))),
          Vector(Vector(Some(hex"00000001"), None))
        )
      ),
      "00000002 00000001 00000002 0002 6b73 0001 74 0001 61 0009 0001 62 000d 00000001 00000004 00000001 ffffffff"
    )

  test("RESULT Rows with per-column table specs"):
    assertResponse(
      Response.Result(
        ResultBody.Rows(
          RowsMetadata(2, None, Some(List(a, b.copy(table = "u")))),
          Vector.empty
        )
      ),
      "00000002 00000000 00000002 0002 6b73 0001 74 0001 61 0009 0002 6b73 0001 75 0001 62 000d 00000000"
    )

  test("RESULT Rows without metadata, with a paging state"):
    assertResponse(
      Response.Result(ResultBody.Rows(RowsMetadata(2, Some(hex"cafe"), None), Vector.empty)),
      "00000002 00000006 00000002 00000002 cafe 00000000"
    )

  test("RESULT Rows rejects a rows_count the remaining input cannot hold, before allocating"):
    // two columns, rows_count 2^31-1, one cell of input
    assert(
      Messages
        .decodeResponse(V4, Opcode.Result, bytes("00000002 00000004 00000002 7fffffff 00000000"))
        .isFailure
    )
    // zero columns: rows take no bytes, so any non-zero rows_count is rejected
    assert(
      Messages
        .decodeResponse(V4, Opcode.Result, bytes("00000002 00000004 00000000 7fffffff"))
        .isFailure
    )
    assertResponse(
      Response.Result(ResultBody.Rows(RowsMetadata(0, None, None), Vector.empty)),
      "00000002 00000004 00000000 00000000"
    )

  /** `hex` as a bit vector of `size`-byte pieces joined with `++`, as a body reassembled from v5
    * segments is.
    */
  private def inPieces(hex: String, size: Int): BitVector =
    bytes(hex).grouped(size.toLong).foldLeft(BitVector.empty)(_ ++ _.bits)

  test("RESULT Rows: empty, null and negative-length cells, from a body in pieces"):
    // no metadata, 3 columns, 2 rows; any negative length is a null cell; 2 bytes follow the rows
    val body =
      "00000002 00000004 00000003 00000002" +
        " 00000000 ffffffff 00000002 abcd" +
        " fffffffe 00000001 01 00000000" +
        " beef"
    val expected = ResultBody.Rows(
      RowsMetadata(3, None, None),
      Vector(
        Vector(Some(ByteVector.empty), None, Some(hex"abcd")),
        Vector(None, Some(hex"01"), Some(ByteVector.empty))
      )
    )
    List(1, 3, 64).foreach { size =>
      assertEquals(
        ResultBody.codec(V4).decode(inPieces(body, size)),
        Attempt.successful(scodec.DecodeResult[ResultBody](expected, hex"beef".bits)),
        s"pieces of $size bytes"
      )
    }

  test("RESULT Rows: a cell longer than the input, or a cut-off length, is rejected"):
    // 1 column: the cell says 5 bytes, 2 follow
    assert(
      Messages
        .decodeResponse(
          V4,
          Opcode.Result,
          bytes("00000002 00000004 00000001 00000001 00000005 abcd")
        )
        .isFailure
    )
    // 2 columns: the first cell is whole, the length of the second has 3 of its 4 bytes
    assert(
      Messages
        .decodeResponse(
          V4,
          Opcode.Result,
          bytes("00000002 00000004 00000002 00000001 00000001 01 000000")
        )
        .isFailure
    )

  test("RESULT Rows rejects rows of the wrong width"):
    assert(
      Messages
        .encodeResponse(
          V4,
          Response.Result(ResultBody.Rows(RowsMetadata(2, None, None), Vector(Vector(None))))
        )
        .isFailure
    )

  test("RESULT Prepared"):
    assertResponse(
      Response.Result(
        ResultBody
          .Prepared(hex"cafe", None, PreparedMetadata(List(0), List(a, b)), RowsMetadata.empty)
      ),
      "00000004 0002 cafe 00000001 00000002 00000001 0000 0002 6b73 0001 74 0001 61 0009 0001 62 000d 00000004 00000000"
    )
    assertResponse(
      Response.Result(
        ResultBody.Prepared(hex"01", None, PreparedMetadata(Nil, Nil), RowsMetadata.empty)
      ),
      "00000004 0001 01 00000000 00000000 00000000 00000004 00000000"
    )

  test("RESULT SchemaChange for each target shape"):
    assertResponse(
      Response.Result(
        ResultBody.SchemaChanged(SchemaChange(ChangeType.Created, SchemaTarget.Table("ks", "t")))
      ),
      "00000005 0007 43524541544544 0005 5441424c45 0002 6b73 0001 74"
    )
    assertResponse(
      Response.Result(
        ResultBody.SchemaChanged(SchemaChange(ChangeType.Dropped, SchemaTarget.Keyspace("ks")))
      ),
      "00000005 0007 44524f50504544 0008 4b45595350414345 0002 6b73"
    )
    assertResponse(
      Response.Result(
        ResultBody.SchemaChanged(
          SchemaChange(ChangeType.Updated, SchemaTarget.Function("ks", "f", List("int")))
        )
      ),
      "00000005 0007 55504441544544 0008 46554e4354494f4e 0002 6b73 0001 66 0001 0003 696e74"
    )

  // ---- events -----------------------------------------------------------------------------

  test("EVENT TOPOLOGY_CHANGE and STATUS_CHANGE"):
    assertResponse(
      Response.Event(
        EventBody
          .TopologyChange(TopologyChangeType.NewNode, SocketAddress(ip"127.0.0.1", port"9042"))
      ),
      "000f 544f504f4c4f47595f4348414e4745 0008 4e45575f4e4f4445 04 7f000001 00002352"
    )
    assertResponse(
      Response.Event(
        EventBody.StatusChange(StatusChangeType.Down, SocketAddress(ip"127.0.0.1", port"9042"))
      ),
      "000d 5354415455535f4348414e4745 0004 444f574e 04 7f000001 00002352"
    )

  test("EVENT SCHEMA_CHANGE"):
    assertResponse(
      Response.Event(
        EventBody.SchemaChanged(SchemaChange(ChangeType.Created, SchemaTarget.Table("ks", "t")))
      ),
      "000d 534348454d415f4348414e4745 0007 43524541544544 0005 5441424c45 0002 6b73 0001 74"
    )

  // ---- whole frames -----------------------------------------------------------------------

  test("request envelope"):
    assertEquals(
      Messages.requestEnvelope(V4, 1, Request.Options),
      Attempt.successful(
        Envelope(V4, Direction.Request, Flags.empty, 1, Opcode.Options, ByteVector.empty)
      )
    )

  test("response envelope with a warning decodes to a typed body"):
    val envelope =
      Envelope(
        V4,
        Direction.Response,
        Flags.Warning,
        1,
        Opcode.Result,
        bytes("0001 0001 77 00000001")
      )
    assertEquals(
      Messages.decodeResponseEnvelope(envelope),
      Attempt.successful(FrameBody(None, List("w"), Map.empty, Response.Result(ResultBody.Void)))
    )
    assertEquals(
      Messages.responseEnvelope(
        V4,
        1,
        FrameBody(None, List("w"), Map.empty, Response.Result(ResultBody.Void))
      ),
      Attempt.successful(envelope)
    )

  test("envelopes are checked for direction"):
    val request = Envelope(V4, Direction.Request, Flags.empty, 1, Opcode.Options, ByteVector.empty)
    assert(Messages.decodeResponseEnvelope(request).isFailure)
    assertEquals(
      Messages.decodeRequestEnvelope(request),
      Attempt.successful(FrameBody(Request.Options))
    )
    val response = Envelope(V4, Direction.Response, Flags.empty, 1, Opcode.Ready, ByteVector.empty)
    assert(Messages.decodeRequestEnvelope(response).isFailure)
