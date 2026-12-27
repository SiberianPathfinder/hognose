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

import munit.ScalaCheckSuite
import org.scalacheck.{Arbitrary, Gen, Prop}
import org.scalacheck.Prop.forAll
import scodec.{Attempt, Codec}
import scodec.bits.ByteVector
import hognose.protocol.Generators.*
import hognose.protocol.{Consistency, ProtocolVersion}
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.frame.{FrameBody, Opcode}
import hognose.protocol.notation.Notation

/** Roundtrip and rejection properties for the message codecs (spec §4, §9). Every property that
  * depends on the protocol version runs once for v4 and once for v5.
  */
class MessagePropertySuite extends ScalaCheckSuite:

  /** `decode(encode(a))` gives back `a` and consumes every bit. */
  private def roundtrips[A](codec: Codec[A])(a: A): Boolean =
    codec
      .encode(a)
      .flatMap(codec.decode)
      .toOption
      .exists(result => result.value == a && result.remainder.isEmpty)

  /** Encodes a request body and decodes it back with its opcode. */
  private def requestRoundtrips(version: ProtocolVersion)(request: Request): Boolean =
    Messages
      .encodeRequest(version, request)
      .flatMap(Messages.decodeRequest(version, request.opcode, _)) ==
      Attempt.successful(request)

  /** Encodes a response body and decodes it back with its opcode. */
  private def responseRoundtrips(version: ProtocolVersion)(response: Response): Boolean =
    Messages
      .encodeResponse(version, response)
      .flatMap(Messages.decodeResponse(version, response.opcode, _)) ==
      Attempt.successful(response)

  /** An ERROR with a code that no case covers. Its details run to the end of the body, so it
    * absorbs any trailing bytes and is excluded from the trailing-byte property.
    */
  private def isUnknownError(response: Response): Boolean = response match
    case Response.Error(ErrorBody(_: ErrorKind.Unknown, _)) => true
    case _                                                  => false

  /** A response frame body: every optional prefix may be present. */
  private def responseBody(version: ProtocolVersion): Gen[FrameBody[Response]] =
    for
      id       <- Gen.option(uuid)
      warnings <- Gen.listOf(utf8String)
      custom   <- Gen.mapOf(Gen.zip(utf8String, Gen.option(byteVector)))
      message  <- response(version)
    yield FrameBody(id, warnings, custom, message)

  /** Registers one property per protocol version, with the version in its name. */
  private def perVersion(name: String)(body: ProtocolVersion => Prop): Unit =
    ProtocolVersion.values.foreach(version => property(s"$name ($version)")(body(version)))

  perVersion("prepared metadata roundtrips, from one table or from mixed tables"): v =>
    forAll(preparedMetadata)(roundtrips(PreparedMetadata.codec(v)))

  property("schema changes roundtrip for every target shape"):
    forAll(schemaChange)(roundtrips(SchemaChange.codec))

  property("event bodies roundtrip for every event type and change"):
    forAll(eventBody)(roundtrips(EventBody.codec))

  perVersion("query parameters roundtrip, with positional and named values and v5 fields"): v =>
    forAll(queryParameters(v))(roundtrips(QueryParameters.codec(v)))

  perVersion("rows metadata roundtrips, from one table, mixed tables, and with Metadata_changed"):
    v => forAll(rowsMetadata(v))(roundtrips(RowsMetadata.codec(v)))

  perVersion("result bodies roundtrip, including Rows with 0 to 20 rows"): v =>
    forAll(resultBody(v))(result => responseRoundtrips(v)(Response.Result(result)))

  perVersion("every request roundtrips through encodeRequest and decodeRequest"): v =>
    forAll(request(v))(requestRoundtrips(v))

  perVersion("every response roundtrips through encodeResponse and decodeResponse"): v =>
    forAll(response(v))(responseRoundtrips(v))

  perVersion("every error kind roundtrips, including Unknown codes"): v =>
    forAll(errorBody(v))(body => responseRoundtrips(v)(Response.Error(body)))

  perVersion("Unknown with a code that has its own case cannot be encoded"): v =>
    forAll(Gen.oneOf(listedErrorCodes.toSeq), byteVector, utf8String) { (code, details, text) =>
      Messages
        .encodeResponse(v, Response.Error(ErrorBody(ErrorKind.Unknown(code, details), text)))
        .isFailure
    }

  perVersion("request envelopes roundtrip with any stream and tracing"): v =>
    forAll(Arbitrary.arbShort.arbitrary, request(v), Gen.oneOf(true, false)) {
      (stream, request, tracing) =>
        val payload = Map.empty[String, Option[ByteVector]]
        Messages
          .requestEnvelope(v, stream, request, tracing, payload)
          .flatMap(Messages.decodeRequestEnvelope(_)) ==
          Attempt.successful(FrameBody(None, Nil, payload, request))
    }

  perVersion("request envelopes keep custom payloads"): v =>
    forAll(
      Arbitrary.arbShort.arbitrary,
      request(v),
      Gen.mapOf(Gen.zip(utf8String, Gen.option(byteVector)))
    ) { (stream, request, payload) =>
      Messages
        .requestEnvelope(v, stream, request, customPayload = payload)
        .flatMap(Messages.decodeRequestEnvelope(_)) ==
        Attempt.successful(FrameBody(None, Nil, payload, request))
    }

  perVersion("response envelopes roundtrip with any prefixes"): v =>
    forAll(Arbitrary.arbShort.arbitrary, responseBody(v)) { (stream, body) =>
      Messages
        .responseEnvelope(v, stream, body)
        .flatMap(Messages.decodeResponseEnvelope(_)) == Attempt.successful(body)
    }

  perVersion("a request body with one extra trailing byte is rejected"): v =>
    forAll(request(v), Arbitrary.arbByte.arbitrary) { (request, extra) =>
      Messages
        .encodeRequest(v, request)
        .flatMap(bytes => Messages.decodeRequest(v, request.opcode, bytes :+ extra))
        .isFailure
    }

  // An ERROR with an unknown code keeps every trailing byte in its details, so it is not a
  // trailing-byte failure. The generator filters those out instead of accepting them.
  perVersion("a response body with one extra trailing byte is rejected, except Unknown errors"):
    v =>
      forAll(response(v).suchThat(!isUnknownError(_)), Arbitrary.arbByte.arbitrary) {
        (response, extra) =>
          Messages
            .encodeResponse(v, response)
            .flatMap(bytes => Messages.decodeResponse(v, response.opcode, bytes :+ extra))
            .isFailure
      }

  /** Rows metadata, plus a rows_count too large for the cells that follow, and those cells. Each
    * cell is at least 4 bytes, so a count above the available bytes divided by `4 * columnCount`
    * (or any count above 0 when there are no columns) cannot be satisfied.
    */
  private def overflowingRows(v: ProtocolVersion): Gen[(RowsMetadata, Int, ByteVector)] =
    for
      metadata <- rowsMetadata(v)
      tail     <- byteVector
      perRow  = 4L * metadata.columnCount
      minimum = if perRow == 0L then 1L else tail.size / perRow + 1
      count <- Gen.choose(minimum, Int.MaxValue.toLong)
    yield (metadata, count.toInt, tail)

  perVersion("a rows_count the remaining input cannot hold fails before any row is read"): v =>
    forAll(overflowingRows(v)) { case (metadata, count, tail) =>
      Wire
        .concat(
          Notation.int.encode(0x0002),
          RowsMetadata.codec(v).encode(metadata),
          Notation.int.encode(count),
          Attempt.successful(tail.bits)
        )
        .map(_.bytes)
        .flatMap(Messages.decodeResponse(v, Opcode.Result, _))
        .isFailure
    }

  // ---- v5-only fields are rejected in v4 ----------------------------------------------------

  property("keyspace and now_in_seconds in query parameters fail to encode in v4"):
    forAll(queryParameters(V4), utf8String, Arbitrary.arbInt.arbitrary) { (params, ks, now) =>
      QueryParameters.codec(V4).encode(params.copy(keyspace = Some(ks))).isFailure &&
      QueryParameters.codec(V4).encode(params.copy(nowInSeconds = Some(now))).isFailure
    }

  property("a v5 query parameters keyspace or now_in_seconds roundtrips in v5"):
    forAll(queryParameters(V5), utf8String, Arbitrary.arbInt.arbitrary) { (params, ks, now) =>
      roundtrips(QueryParameters.codec(V5))(params.copy(keyspace = Some(ks))) &&
      roundtrips(QueryParameters.codec(V5))(params.copy(nowInSeconds = Some(now)))
    }

  property("PREPARE keyspace fails to encode in v4 and roundtrips in v5"):
    forAll(utf8String, utf8String) { (query, ks) =>
      requestRoundtrips(V5)(Request.Prepare(query, Some(ks))) &&
      requestRoundtrips(V4)(Request.Prepare(query)) &&
      Messages.encodeRequest(V4, Request.Prepare(query, Some(ks))).isFailure
    }

  property("EXECUTE needs a result metadata id in v5 and forbids one in v4"):
    forAll(byteVector, byteVector, queryParameters(V5)) { (id, resultId, params) =>
      Messages.encodeRequest(V5, Request.Execute(id, None, params)).isFailure &&
      Messages.encodeRequest(V4, Request.Execute(id, Some(resultId), params)).isFailure &&
      requestRoundtrips(V5)(Request.Execute(id, Some(resultId), params))
    }

  ProtocolVersion.values.foreach { version =>
    property(s"EXECUTE written directly has the bytes of its codec ($version)"):
      forAll(byteVector, Gen.option(byteVector), queryParameters(version)) {
        (id, resultId, params) =>
          val execute: Request.Execute = new Request.Execute(id, resultId, params)
          val byCodec = Messages.executeBody(version).encode(execute).toOption.map(_.bytes)
          val rare    = params.keyspace.isDefined || params.nowInSeconds.isDefined ||
            params.values.isInstanceOf[QueryValues.Named]
          Messages.directExecute(version, execute) == byCodec.filterNot(_ => rare)
      }
  }

  property("a Prepared result needs a result metadata id in v5 and forbids one in v4"):
    forAll(byteVector, preparedMetadata, rowsMetadata(V4)) { (id, metadata, result) =>
      val prepared = (resultId: Option[ByteVector]) =>
        Response.Result(ResultBody.Prepared(id, resultId, metadata, result))
      Messages.encodeResponse(V5, prepared(None)).isFailure &&
      Messages.encodeResponse(V4, prepared(Some(id))).isFailure &&
      responseRoundtrips(V5)(prepared(Some(id)))
    }

  property("Metadata_changed needs columns and does not exist in v4"):
    forAll(columns, byteVector) { (cols, id) =>
      val changed = RowsMetadata(cols.size, None, Some(cols), Some(id))
      RowsMetadata.codec(V5).encode(RowsMetadata(0, None, None, Some(id))).isFailure &&
      RowsMetadata.codec(V4).encode(changed).isFailure &&
      roundtrips(RowsMetadata.codec(V5))(changed)
    }

  property("BATCH keyspace and now_in_seconds fail to encode in v4 and roundtrip in v5"):
    forAll(batchQuery, utf8String, Arbitrary.arbInt.arbitrary) { (query, ks, now) =>
      val batch: Request.Batch =
        Request.Batch(BatchType.Logged, List(query), Consistency.One)
      Messages.encodeRequest(V4, batch.copy(keyspace = Some(ks))).isFailure &&
      Messages.encodeRequest(V4, batch.copy(nowInSeconds = Some(now))).isFailure &&
      requestRoundtrips(V5)(batch.copy(keyspace = Some(ks), nowInSeconds = Some(now)))
    }

  property("reasons, contentions and CAS-only rules hold in each version"):
    forAll(consistency, failureReason, ipv4, Arbitrary.arbInt.arbitrary) {
      (cl, reason, ip, count) =>
        val reasons = Map(ip -> reason)
        // A count that matches the one reason would be valid in v5, so the wrong count is 0 then.
        val wrongCount = if count == 1 then 0 else count
        Messages
          .encodeResponse(
            V4,
            Response.Error(ErrorBody(ErrorKind.ReadFailure(cl, 0, 1, 1, true, reasons), ""))
          )
          .isFailure &&
        Messages
          .encodeResponse(
            V5,
            Response.Error(
              ErrorBody(ErrorKind.ReadFailure(cl, 0, 1, wrongCount, true, reasons), "")
            )
          )
          .isFailure &&
        Messages
          .encodeResponse(
            V4,
            Response.Error(ErrorBody(ErrorKind.WriteTimeout(cl, 0, 1, WriteType.Cas, Some(1)), ""))
          )
          .isFailure &&
        Messages
          .encodeResponse(
            V5,
            Response.Error(ErrorBody(ErrorKind.WriteTimeout(cl, 0, 1, WriteType.Cas, None), ""))
          )
          .isFailure &&
        responseRoundtrips(V5)(
          Response.Error(ErrorBody(ErrorKind.ReadFailure(cl, 0, 1, 1, true, reasons), ""))
        )
    }
