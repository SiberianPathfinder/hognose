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
import scodec.codecs as C
import scodec.codecs.discriminated
import hognose.protocol.{Consistency, ProtocolVersion, Value}
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.notation.Notation
import hognose.protocol.frame.{Direction, Envelope, Frame, FrameBody, Opcode}

import java.nio.ByteBuffer

/** Entry point of the codec layer: typed messages to and from frames.
  *
  * Message decoding is strict: the body must be consumed exactly, and an opcode that does not
  * belong to the expected direction (e.g. QUERY when decoding a response) is an error.
  *
  * Every body codec takes the protocol version. Fields that only exist in v5 fail to encode in v4
  * rather than being dropped; see the scaladoc of [[Request]], [[QueryParameters]], [[ResultBody]],
  * [[RowsMetadata]] and [[ErrorKind]]. The envelope-level functions take the version from the
  * envelope.
  */
object Messages:

  /** The message body, without frame prefixes. */
  def encodeRequest(version: ProtocolVersion, request: Request): Attempt[ByteVector] =
    request match
      case r: Request.Startup      => encodeWith(startupBody, r)
      case r: Request.AuthResponse => encodeWith(authResponseBody, r)
      case Request.Options         => encodeWith(optionsBody, Request.Options)
      case r: Request.Query        => encodeWith(queryBody(version), r)
      case r: Request.Prepare      => encodeWith(prepareBody(version), r)
      case r: Request.Execute      =>
        directExecute(version, r).fold(encodeWith(executeBody(version), r))(Attempt.successful)
      case r: Request.Batch    => encodeWith(batchBody(version), r)
      case r: Request.Register => encodeWith(registerBody, r)

  def decodeRequest(version: ProtocolVersion, opcode: Opcode, body: ByteVector): Attempt[Request] =
    opcode match
      case Opcode.Startup      => decodeWith(startupBody, body)
      case Opcode.AuthResponse => decodeWith(authResponseBody, body)
      case Opcode.Options      => decodeWith(optionsBody, body)
      case Opcode.Query        => decodeWith(queryBody(version), body)
      case Opcode.Prepare      => decodeWith(prepareBody(version), body)
      case Opcode.Execute      => decodeWith(executeBody(version), body)
      case Opcode.Batch        => decodeWith(batchBody(version), body)
      case Opcode.Register     => decodeWith(registerBody, body)
      case other => Attempt.failure(Err(s"opcode 0x${other.code.toHexString} is not a request"))

  def encodeResponse(version: ProtocolVersion, response: Response): Attempt[ByteVector] =
    response match
      case r: Response.Error         => encodeWith(errorBody(version), r)
      case Response.Ready            => encodeWith(readyBody, Response.Ready)
      case r: Response.Authenticate  => encodeWith(authenticateBody, r)
      case r: Response.Supported     => encodeWith(supportedBody, r)
      case r: Response.Result        => encodeWith(resultBody(version), r)
      case r: Response.Event         => encodeWith(eventBody, r)
      case r: Response.AuthChallenge => encodeWith(authChallengeBody, r)
      case r: Response.AuthSuccess   => encodeWith(authSuccessBody, r)

  def decodeResponse(
      version: ProtocolVersion,
      opcode: Opcode,
      body: ByteVector
  ): Attempt[Response] =
    opcode match
      case Opcode.Error         => decodeWith(errorBody(version), body)
      case Opcode.Ready         => decodeWith(readyBody, body)
      case Opcode.Authenticate  => decodeWith(authenticateBody, body)
      case Opcode.Supported     => decodeWith(supportedBody, body)
      case Opcode.Result        => decodeWith(resultBody(version), body)
      case Opcode.Event         => decodeWith(eventBody, body)
      case Opcode.AuthChallenge => decodeWith(authChallengeBody, body)
      case Opcode.AuthSuccess   => decodeWith(authSuccessBody, body)
      case other => Attempt.failure(Err(s"opcode 0x${other.code.toHexString} is not a response"))

  /** A complete request frame. See [[hognose.protocol.frame.Frame.encode]] for `tracing`.
    */
  def requestEnvelope(
      version: ProtocolVersion,
      stream: Short,
      request: Request,
      tracing: Boolean = false,
      customPayload: Map[String, Option[ByteVector]] = Map.empty
  ): Attempt[Envelope] =
    encodeRequest(version, request).flatMap { bytes =>
      Frame.encode(
        version,
        Direction.Request,
        stream,
        request.opcode,
        FrameBody(None, Nil, customPayload, bytes),
        tracing
      )
    }

  /** A complete response frame, as a server or a test double would send it. */
  def responseEnvelope(
      version: ProtocolVersion,
      stream: Short,
      body: FrameBody[Response]
  ): Attempt[Envelope] =
    encodeResponse(version, body.message).flatMap { bytes =>
      Frame.encode(
        version,
        Direction.Response,
        stream,
        body.message.opcode,
        body.copy(message = bytes)
      )
    }

  /** Fails for a frame sent in the response direction. */
  def decodeRequestEnvelope(envelope: Envelope): Attempt[FrameBody[Request]] =
    if envelope.direction != Direction.Request then
      Attempt.failure(Err("expected a request frame, but the frame was sent as a response"))
    else
      for
        body    <- Frame.decode(envelope)
        message <- decodeRequest(envelope.version, envelope.opcode, body.message)
      yield body.copy(message = message)

  /** Fails for a frame sent in the request direction. */
  def decodeResponseEnvelope(envelope: Envelope): Attempt[FrameBody[Response]] =
    if envelope.direction != Direction.Response then
      Attempt.failure(Err("expected a response frame, but the frame was sent as a request"))
    else
      for
        body    <- Frame.decode(envelope)
        message <- decodeResponse(envelope.version, envelope.opcode, body.message)
      yield body.copy(message = message)

  // ---- helpers ----------------------------------------------------------------------------

  /** Encodes a body with `codec` and returns its bytes. */
  private def encodeWith[A](codec: Codec[A], value: A): Attempt[ByteVector] =
    codec.encode(value).map(_.bytes)

  /** Decodes a whole body with `codec`; bytes left after the message are an error. */
  private def decodeWith[A](codec: Codec[A], body: ByteVector): Attempt[A] =
    codec.decode(body.bits).flatMap { case DecodeResult(message, rest) =>
      if rest.isEmpty then Attempt.successful(message)
      else Attempt.failure(Err(s"${rest.size / 8} unexpected bytes after the message body"))
    }

  /** A `[string]` that must name one of `all`. */
  private def named[A](what: String, all: List[A])(nameOf: A => String): Codec[A] =
    Notation.string.exmap(
      name => Attempt.fromOption(all.find(nameOf(_) == name), Err(s"unknown $what $name")),
      a => Attempt.successful(nameOf(a))
    )

  // ---- request bodies (spec §4.1) ---------------------------------------------------------

  private val startupBody: Codec[Request.Startup] =
    Notation.stringMap.xmap(Request.Startup(_), _.options)

  private val authResponseBody: Codec[Request.AuthResponse] =
    Notation.bytes.xmap(Request.AuthResponse(_), _.token)

  private val optionsBody: Codec[Request.Options.type] = C.provide(Request.Options)

  /** v4: `<query:long string><query_parameters>`; v5 differs only in the parameters. */
  private def queryBody(version: ProtocolVersion): Codec[Request.Query] =
    (Notation.longString
      .flatZip(_ => QueryParameters.codec(version)))
      .xmap(
        { case (query, parameters) => Request.Query(query, parameters) },
        r => (r.query, r.parameters)
      )

  /** v4: `<query:long string>`. v5: `<query:long string><flags:int>[<keyspace:string>]`. */
  private def prepareBody(version: ProtocolVersion): Codec[Request.Prepare] =
    (Notation.longString
      .flatZip(_ => prepareTail(version)))
      .xmap(
        { case (query, keyspace) => Request.Prepare(query, keyspace) },
        r => (r.query, r.keyspace)
      )

  private val PrepareKeyspaceFlag: Int = 0x01

  /** The v5 tail of PREPARE, `<flags:int>[<keyspace:string>]`. v4 has no tail, so a keyspace fails
    * to encode there.
    */
  private def prepareTail(version: ProtocolVersion): Codec[Option[String]] =
    new Codec[Option[String]]:
      def sizeBound: SizeBound = version match
        case V4 => SizeBound.exact(0L)
        case V5 => SizeBound.atLeast(32L)

      def encode(keyspace: Option[String]): Attempt[BitVector] =
        for
          _    <- Wire.requireV5(version, "keyspace in PREPARE", keyspace.isDefined)
          bits <- version match
            case V4 => Attempt.successful(BitVector.empty)
            case V5 =>
              Wire.concat(
                Notation.int.encode(Wire.when(keyspace.isDefined, PrepareKeyspaceFlag)),
                Wire.optional(keyspace, Notation.string)
              )
        yield bits

      def decode(bits: BitVector): Attempt[DecodeResult[Option[String]]] = version match
        case V4 => Attempt.successful(DecodeResult(None, bits))
        case V5 =>
          for
            flags    <- Notation.int.decode(bits)
            _        <- Wire.checkFlags(flags.value, PrepareKeyspaceFlag, "PREPARE")
            keyspace <- Wire.optionalWhen(
              (flags.value & PrepareKeyspaceFlag) != 0,
              Notation.string,
              flags.remainder
            )
          yield keyspace

  /** v4: `<id:short bytes><query_parameters>`. v5: `<id:short bytes><result_metadata_id:short
    * bytes><query_parameters>`, where the metadata id is required in v5 and forbidden in v4.
    */
  private[message] def executeBody(version: ProtocolVersion): Codec[Request.Execute] =
    (Notation.shortBytes
      .flatZip(_ => Wire.v5Required(version, "EXECUTE result metadata id", Notation.shortBytes))
      .flatZip(_ => QueryParameters.codec(version)))
      .xmap(
        { case ((id, resultMetadataId), parameters) =>
          Request.Execute(id, resultMetadataId, parameters)
        },
        r => ((r.id, r.resultMetadataId), r.parameters)
      )

  /** The bytes of [[executeBody]] written into one array, since every prepared statement sends one.
    * None for what is rare or invalid (named values, a keyspace, now_in_seconds, a missing or
    * misplaced metadata id, a length past `[short]`), which the codec encodes or refuses.
    */
  private[message] def directExecute(
      version: ProtocolVersion,
      r: Request.Execute
  ): Option[ByteVector] =
    val p = r.parameters
    p.values match
      case QueryValues.Positional(values)
          if r.id.size <= MaxShort && values.sizeIs <= MaxShort &&
            r.resultMetadataId.isDefined == (version == V5) &&
            r.resultMetadataId.forall(_.size <= MaxShort) &&
            p.keyspace.isEmpty && p.nowInSeconds.isEmpty =>
        val valuesSize = values.foldLeft(if values.isEmpty then 0L else 2L) {
          case (sum, Value.Present(bytes)) => sum + 4 + bytes.size
          case (sum, _)                    => sum + 4
        }
        val size = 2 + r.id.size + r.resultMetadataId.fold(0L)(2 + _.size) +
          2 + (if version == V5 then 4 else 1) + valuesSize +
          (if p.pageSize.isDefined then 4 else 0) + p.pagingState.fold(0L)(4 + _.size) +
          (if p.serialConsistency.isDefined then 2 else 0) +
          (if p.defaultTimestamp.isDefined then 8 else 0)
        Option.when(size <= Envelope.DefaultMaxBodySize) {
          val out                             = ByteBuffer.allocate(size.toInt)
          def short(n: Int): Unit             = out.putShort(n.toShort): Unit
          def shortBytes(b: ByteVector): Unit = { short(b.size.toInt); b.copyToBuffer(out): Unit }
          def bytes(b: ByteVector): Unit = { out.putInt(b.size.toInt); b.copyToBuffer(out): Unit }
          shortBytes(r.id)
          r.resultMetadataId.foreach(shortBytes)
          short(p.consistency.code)
          val flags = QueryParameters.flagsOf(p)
          if version == V5 then out.putInt(flags): Unit else out.put(flags.toByte): Unit
          if values.nonEmpty then short(values.size)
          values.foreach {
            case Value.Present(b) => bytes(b)
            case Value.Null       => out.putInt(-1): Unit
            case Value.Unset      => out.putInt(-2): Unit
          }
          p.pageSize.foreach(n => out.putInt(n): Unit)
          p.pagingState.foreach(bytes)
          p.serialConsistency.foreach(c => short(c.code))
          p.defaultTimestamp.foreach(n => out.putLong(n): Unit)
          ByteVector.view(out.array)
        }
      case _ => None

  /** The largest `[short]`, which is unsigned. */
  private val MaxShort: Int = 0xffff

  private val registerBody: Codec[Request.Register] =
    Notation
      .shortList(named("event type", EventType.values.toList)(_.name))
      .xmap(
        Request.Register(_),
        _.events
      )

  /** `<kind:byte>` then the statement: kind 0 is `[long string]`, kind 1 is `[short bytes]`. */
  private val batchStatement: Codec[BatchStatement] =
    discriminated[BatchStatement]
      .by(Notation.byte)
      .typecase(0, Notation.longString.xmap[BatchStatement.Text](BatchStatement.Text(_), _.query))
      .typecase(
        1,
        Notation.shortBytes.xmap[BatchStatement.Prepared](BatchStatement.Prepared(_), _.id)
      )

  private val batchQuery: Codec[BatchQuery] =
    (batchStatement
      .flatZip(_ => Notation.shortList(Notation.value)))
      .xmap(
        { case (statement, values) => BatchQuery(statement, values) },
        q => (q.statement, q.values)
      )

  private val batchType: Codec[BatchType] = Notation.byte.exmap(
    code =>
      Attempt.fromOption(BatchType.values.find(_.code == code), Err(s"unknown batch type $code")),
    batchType => Attempt.successful(batchType.code)
  )

  private val BatchSerialFlag: Int    = 0x10
  private val BatchTimestampFlag: Int = 0x20
  private val BatchKeyspaceFlag: Int  = 0x80
  private val BatchNowFlag: Int       = 0x100
  private val BatchKnownV4: Int       = 0x30
  private val BatchKnownV5: Int       = 0x1b0

  /** `<flags>[<serial_consistency>][<timestamp>][<keyspace>][<now_in_seconds>]`. In v4 the flags
    * are a `[byte]` and only serial consistency and timestamp exist; in v5 they are an `[int]` and
    * add keyspace and now in seconds. Flags are derived from the fields. Unknown bits fail on
    * decode, including the names flag 0x40 and the low 4 bits.
    */
  private def batchTail(
      version: ProtocolVersion
  ): Codec[(Option[Consistency], Option[Long], Option[String], Option[Int])] =
    val flagsCodec: Codec[Int] = version match
      case V4 => Notation.byte
      case V5 => Notation.int
    val known: Int = version match
      case V4 => BatchKnownV4
      case V5 => BatchKnownV5

    new Codec[(Option[Consistency], Option[Long], Option[String], Option[Int])]:
      def sizeBound: SizeBound = SizeBound.atLeast(8L)

      def encode(
          tail: (Option[Consistency], Option[Long], Option[String], Option[Int])
      ): Attempt[BitVector] =
        val (serial, timestamp, keyspace, nowInSeconds) = tail
        val flags = Wire.when(serial.isDefined, BatchSerialFlag) |
          Wire.when(timestamp.isDefined, BatchTimestampFlag) |
          Wire.when(keyspace.isDefined, BatchKeyspaceFlag) |
          Wire.when(nowInSeconds.isDefined, BatchNowFlag)
        for
          _    <- Wire.requireV5(version, "keyspace in BATCH", keyspace.isDefined)
          _    <- Wire.requireV5(version, "now_in_seconds in BATCH", nowInSeconds.isDefined)
          bits <- Wire.concat(
            flagsCodec.encode(flags),
            Wire.optional(serial, Notation.consistency),
            Wire.optional(timestamp, Notation.long),
            Wire.optional(keyspace, Notation.string),
            Wire.optional(nowInSeconds, Notation.int)
          )
        yield bits

      def decode(
          bits: BitVector
      ): Attempt[DecodeResult[(Option[Consistency], Option[Long], Option[String], Option[Int])]] =
        for
          flags  <- flagsCodec.decode(bits)
          _      <- Wire.checkFlags(flags.value, known, "batch")
          serial <- Wire.optionalWhen(
            (flags.value & BatchSerialFlag) != 0,
            Notation.consistency,
            flags.remainder
          )
          timestamp <- Wire.optionalWhen(
            (flags.value & BatchTimestampFlag) != 0,
            Notation.long,
            serial.remainder
          )
          keyspace <- Wire.optionalWhen(
            (flags.value & BatchKeyspaceFlag) != 0,
            Notation.string,
            timestamp.remainder
          )
          nowInSeconds <- Wire.optionalWhen(
            (flags.value & BatchNowFlag) != 0,
            Notation.int,
            keyspace.remainder
          )
        yield DecodeResult(
          (serial.value, timestamp.value, keyspace.value, nowInSeconds.value),
          nowInSeconds.remainder
        )

  private def batchBody(version: ProtocolVersion): Codec[Request.Batch] =
    (batchType
      .flatZip(_ => Notation.shortList(batchQuery))
      .flatZip(_ => Notation.consistency)
      .flatZip(_ => batchTail(version)))
      .xmap(
        { case (((kind, queries), consistency), (serial, timestamp, keyspace, nowInSeconds)) =>
          Request.Batch(kind, queries, consistency, serial, timestamp, keyspace, nowInSeconds)
        },
        b =>
          (
            ((b.batchType, b.queries), b.consistency),
            (b.serialConsistency, b.defaultTimestamp, b.keyspace, b.nowInSeconds)
          )
      )

  // ---- response bodies (spec §4.2) --------------------------------------------------------

  private def errorBody(version: ProtocolVersion): Codec[Response.Error] =
    ErrorBody.codec(version).xmap(Response.Error(_), _.error)

  private val readyBody: Codec[Response.Ready.type] = C.provide(Response.Ready)

  private val authenticateBody: Codec[Response.Authenticate] =
    Notation.string.xmap(Response.Authenticate(_), _.authenticator)

  private val supportedBody: Codec[Response.Supported] =
    Notation.stringMultimap.xmap(Response.Supported(_), _.options)

  private def resultBody(version: ProtocolVersion): Codec[Response.Result] =
    ResultBody.codec(version).xmap(Response.Result(_), _.result)

  private val eventBody: Codec[Response.Event] =
    EventBody.codec.xmap(Response.Event(_), _.event)

  private val authChallengeBody: Codec[Response.AuthChallenge] =
    Notation.bytes.xmap(Response.AuthChallenge(_), _.token)

  private val authSuccessBody: Codec[Response.AuthSuccess] =
    Notation.bytes.xmap(Response.AuthSuccess(_), _.token)
