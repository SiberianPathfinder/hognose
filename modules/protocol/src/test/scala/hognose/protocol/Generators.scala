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

package hognose.protocol

import com.comcast.ip4s.{IpAddress, Port, SocketAddress}
import org.scalacheck.{Arbitrary, Gen}
import scodec.Attempt
import scodec.bits.ByteVector
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.frame.Compressor
import hognose.protocol.frame.{Direction, Envelope, Flags, FrameBody, FrameHeader, Opcode}

import java.util.UUID

/** ScalaCheck generators and arbitraries for protocol types, shared by all property suites. */
object Generators:

  /** Random bytes, from empty up to a few hundred. */
  val byteVector: Gen[ByteVector] =
    Gen.listOf(Arbitrary.arbByte.arbitrary).map(bytes => ByteVector(bytes.toArray))

  /** A bound value: present bytes, null, or unset. */
  val value: Gen[Value] = Gen.frequency[Value](
    8 -> byteVector.map(Value.Present(_)),
    1 -> Gen.const(Value.Null),
    1 -> Gen.const(Value.Unset)
  )

  /** Any consistency level. */
  val consistency: Gen[Consistency] = Gen.oneOf(Consistency.values.toIndexedSeq)

  /** A UUID with random bits. */
  val uuid: Gen[UUID] = Gen.uuid

  /** Text with random code points, excluding surrogates, so it always encodes to valid UTF-8. */
  val utf8String: Gen[String] =
    Gen
      .listOf(Gen.choose(0, 0x10ffff).suchThat(cp => cp < 0xd800 || cp > 0xdfff))
      .map(codePoints => codePoints.map(cp => Character.toChars(cp).mkString).mkString)

  /** An IPv4 address built from four random bytes. */
  val ipv4: Gen[IpAddress] = address(4)

  /** An IPv6 address built from sixteen random bytes. */
  val ipv6: Gen[IpAddress] = address(16)

  /** A port in 0..65535. */
  val port: Gen[Port] =
    defined(Gen.choose(Port.MinValue, Port.MaxValue).map(Port.fromInt))

  /** An IPv4 or IPv6 socket address with a port in 0..65535. */
  val socketAddress: Gen[SocketAddress[IpAddress]] =
    for
      ip <- Gen.oneOf(ipv4, ipv6)
      p  <- port
    yield SocketAddress(ip, p)

  given Arbitrary[ByteVector]               = Arbitrary(byteVector)
  given Arbitrary[Value]                    = Arbitrary(value)
  given Arbitrary[Consistency]              = Arbitrary(consistency)
  given Arbitrary[UUID]                     = Arbitrary(uuid)
  given Arbitrary[SocketAddress[IpAddress]] = Arbitrary(socketAddress)

  private def address(size: Int): Gen[IpAddress] =
    defined(
      Gen
        .listOfN(size, Arbitrary.arbByte.arbitrary)
        .map(bytes => IpAddress.fromBytes(bytes.toArray))
    )

  /** Unwraps generated options, discarding the `None` cases. */
  private def defined[A](gen: Gen[Option[A]]): Gen[A] = gen.flatMap {
    case Some(a) => Gen.const(a)
    case None    => Gen.fail
  }

  /** Either direction of a frame. */
  val direction: Gen[Direction] = Gen.oneOf(Direction.values.toIndexedSeq)

  /** Any flags byte, including bits the protocol does not define. */
  val flags: Gen[Flags] = Gen.choose(0, 255).map(Flags.fromByte)

  /** Any opcode from 0x00 to 0x10. */
  val opcode: Gen[Opcode] = Gen.oneOf(Opcode.values.toIndexedSeq)

  /** Bitwise NOT of every byte: a reversible stand-in for lz4. */
  object NotCompressor extends Compressor:
    val name                                             = "not"
    def compress(bytes: ByteVector): Attempt[ByteVector] = Attempt.successful(bytes.not)
    def decompress(bytes: ByteVector, maxLength: Int): Attempt[ByteVector] =
      Attempt.successful(bytes.not)

  /** Either protocol version. */
  val anyVersion: Gen[ProtocolVersion] = Gen.oneOf(ProtocolVersion.values.toIndexedSeq)

  /** A frame header with either version, any signed stream id and a non-negative body length. */
  val frameHeader: Gen[FrameHeader] =
    for
      v <- anyVersion
      d <- direction
      f <- flags
      s <- Arbitrary.arbShort.arbitrary
      o <- opcode
      l <- Gen.choose(0, Int.MaxValue)
    yield FrameHeader(v, d, f, s, o, l)

  /** A raw frame of either version whose body is any byte vector. */
  val envelope: Gen[Envelope] =
    for
      v <- anyVersion
      d <- direction
      f <- flags
      s <- Arbitrary.arbShort.arbitrary
      o <- opcode
      b <- byteVector
    yield Envelope(v, d, f, s, o, b)

  /** A raw protocol v5 envelope whose body is any byte vector: the input of segment packing. */
  val v5Envelope: Gen[Envelope] =
    for
      d <- direction
      f <- flags
      s <- Arbitrary.arbShort.arbitrary
      o <- opcode
      b <- byteVector
    yield Envelope(V5, d, f, s, o, b)

  /** A frame body with every optional prefix possibly present. */
  val frameBody: Gen[FrameBody[ByteVector]] =
    for
      id       <- Gen.option(uuid)
      warnings <- Gen.listOf(utf8String)
      custom   <- Gen.mapOf(Gen.zip(utf8String, Gen.option(byteVector)))
      message  <- byteVector
    yield FrameBody(id, warnings, custom, message)

  /** Any column type, with collections, UDTs, tuples and vectors nested up to three levels deep.
    * Tuples may be empty. Custom names are `org.example.<identifier>`, which
    * [[types.DataType.fromClassName]] rejects.
    */
  val dataType: Gen[types.DataType] = dataTypeOfDepth(3, emptyTuples = true)

  /** Like [[dataType]], but without empty tuples, so every generated type reads back from its
    * marshal class name: `TupleType()` has no class name that [[types.DataType.fromClassName]]
    * accepts.
    */
  val classNameDataType: Gen[types.DataType] = dataTypeOfDepth(3, emptyTuples = false)

  private def dataTypeOfDepth(depth: Int, emptyTuples: Boolean): Gen[types.DataType] =
    import types.DataType as D
    val simple: Gen[types.DataType] = Gen.oneOf[types.DataType](
      D.Ascii,
      D.Bigint,
      D.Blob,
      D.Boolean,
      D.Counter,
      D.Decimal,
      D.Double,
      D.Float,
      D.Int,
      D.Timestamp,
      D.Uuid,
      D.Varchar,
      D.Varint,
      D.Timeuuid,
      D.Inet,
      D.Date,
      D.Time,
      D.Smallint,
      D.Tinyint,
      D.Duration
    )
    val custom: Gen[types.DataType] = Gen.identifier.map(name => D.Custom(s"org.example.$name"))
    if depth <= 0 then Gen.frequency[types.DataType](4 -> simple, 1 -> custom)
    else
      val inner: Gen[types.DataType] = dataTypeOfDepth(depth - 1, emptyTuples)
      // Vector elements never hold an empty tuple: their class name would not read back.
      val element: Gen[types.DataType] = dataTypeOfDepth(depth - 1, emptyTuples = false)
      val udt: Gen[types.DataType]     =
        for
          keyspace <- Gen.identifier
          name     <- Gen.identifier
          fields   <- Gen.choose(0, 4).flatMap { n =>
            Gen.listOfN(n, Gen.zip(Gen.identifier, inner))
          }
        yield D.Udt(keyspace, name, fields)
      Gen.frequency[types.DataType](
        4 -> simple,
        1 -> custom,
        2 -> inner.map(D.List(_)),
        2 -> inner.map(D.Set(_)),
        2 -> Gen.zip(inner, inner).map { case (key, value) => D.Map(key, value) },
        2 -> Gen
          .choose(if emptyTuples then 0 else 1, 4)
          .flatMap(n => Gen.listOfN(n, inner))
          .map(D.Tuple(_)),
        2 -> udt,
        2 -> Gen.zip(element, Gen.choose(1, 8)).map { case (element, dimension) =>
          D.Vector(element, dimension)
        }
      )

  // ---- messages -------------------------------------------------------------------------

  /** Up to six elements, so generated messages stay small. */
  private def few[A](gen: Gen[A]): Gen[List[A]] = Gen.choose(0, 6).flatMap(Gen.listOfN(_, gen))

  /** Any 64-bit integer. */
  private val anyLong: Gen[Long] = Arbitrary.arbLong.arbitrary

  /** Any 32-bit integer, including negative and out-of-range values. */
  private val anyInt: Gen[Int] = Arbitrary.arbInt.arbitrary

  /** A value that exists only in v5: always `None` in v4, `Some` or `None` in v5. */
  def v5Optional[A](version: ProtocolVersion, gen: Gen[A]): Gen[Option[A]] =
    version match
      case V4 => Gen.const(None)
      case V5 => Gen.option(gen)

  /** A value that exists only in v5 and is required there: always `None` in v4, `Some` in v5. */
  def v5Required[A](version: ProtocolVersion, gen: Gen[A]): Gen[Option[A]] =
    version match
      case V4 => Gen.const(None)
      case V5 => gen.map(Some(_))

  /** Query values: positional (possibly empty) or named (possibly empty). */
  val queryValues: Gen[message.QueryValues] = Gen.oneOf[message.QueryValues](
    few(value).map(message.QueryValues.Positional(_)),
    few(Gen.zip(utf8String, value)).map(message.QueryValues.Named(_))
  )

  /** Any `<query_parameters>` for `version`, with each optional field present or absent. The v5
    * fields (keyspace, now in seconds) stay absent in v4.
    */
  def queryParameters(version: ProtocolVersion): Gen[message.QueryParameters] =
    for
      cl       <- consistency
      values   <- queryValues
      skip     <- Gen.oneOf(true, false)
      size     <- Gen.option(Gen.choose(1, 100000))
      state    <- Gen.option(byteVector)
      serial   <- Gen.option(consistency)
      ts       <- Gen.option(anyLong)
      keyspace <- v5Optional(version, utf8String)
      now      <- v5Optional(version, anyInt)
    yield message.QueryParameters(cl, values, skip, size, state, serial, ts, keyspace, now)

  /** A column spec with a random keyspace, table, name and type. */
  private def columnIn(keyspace: String, table: String): Gen[message.ColumnSpec] =
    for
      name    <- utf8String
      colType <- dataType
    yield message.ColumnSpec(keyspace, table, name, colType)

  /** Column specs that all come from one table, so the encoder can use the global table spec. */
  val singleTableColumns: Gen[List[message.ColumnSpec]] =
    for
      keyspace <- utf8String
      table    <- utf8String
      columns  <- few(columnIn(keyspace, table))
    yield columns

  /** Column specs from several tables, each column with its own keyspace and table. */
  val mixedTableColumns: Gen[List[message.ColumnSpec]] =
    few(for
      keyspace <- utf8String
      table    <- utf8String
      column   <- columnIn(keyspace, table)
    yield column)

  /** Either one table or a mix of tables. */
  val columns: Gen[List[message.ColumnSpec]] = Gen.oneOf(singleTableColumns, mixedTableColumns)

  /** Rows metadata for `version`: with column specs, or without them (No_metadata) and with any
    * column count. Only v5 metadata carries a new metadata id, and only with column specs, since
    * Metadata_changed excludes No_metadata.
    */
  def rowsMetadata(version: ProtocolVersion): Gen[message.RowsMetadata] =
    Gen.oneOf[message.RowsMetadata](
      for
        cols  <- columns
        state <- Gen.option(byteVector)
        newId <- v5Optional(version, byteVector)
      yield message.RowsMetadata(cols.size, state, Some(cols), newId),
      for
        count <- Gen.choose(0, 6)
        state <- Gen.option(byteVector)
      yield message.RowsMetadata(count, state, None)
    )

  /** Prepared metadata with any partition key indices and column specs. */
  val preparedMetadata: Gen[message.PreparedMetadata] =
    for
      keys <- few(Gen.choose(0, 0xffff))
      cols <- columns
    yield message.PreparedMetadata(keys, cols)

  /** Any schema change target, with every option shape. */
  val schemaTarget: Gen[message.SchemaTarget] =
    Gen.oneOf[message.SchemaTarget](
      utf8String.map(message.SchemaTarget.Keyspace(_)),
      Gen.zip(utf8String, utf8String).map { case (ks, table) =>
        message.SchemaTarget.Table(ks, table)
      },
      Gen.zip(utf8String, utf8String).map { case (ks, name) =>
        message.SchemaTarget.Type(ks, name)
      },
      Gen.zip(utf8String, utf8String, few(utf8String)).map { case (ks, name, args) =>
        message.SchemaTarget.Function(ks, name, args)
      },
      Gen.zip(utf8String, utf8String, few(utf8String)).map { case (ks, name, args) =>
        message.SchemaTarget.Aggregate(ks, name, args)
      }
    )

  /** A schema change of any change type and target. */
  val schemaChange: Gen[message.SchemaChange] =
    for
      changeType <- Gen.oneOf(message.ChangeType.values.toIndexedSeq)
      target     <- schemaTarget
    yield message.SchemaChange(changeType, target)

  /** A RESULT Rows body for `version` with 0 to 20 rows, each as wide as the metadata says. */
  private def rowsResult(version: ProtocolVersion): Gen[message.ResultBody] =
    for
      metadata <- rowsMetadata(version)
      rowCount <- if metadata.columnCount == 0 then Gen.const(0) else Gen.choose(0, 20)
      rows     <- Gen.listOfN(
        rowCount,
        Gen.listOfN(metadata.columnCount, Gen.option(byteVector)).map(_.toVector)
      )
    yield message.ResultBody.Rows(metadata, rows.toVector)

  /** Any RESULT body for `version`: every kind. */
  def resultBody(version: ProtocolVersion): Gen[message.ResultBody] =
    Gen.oneOf[message.ResultBody](
      Gen.const(message.ResultBody.Void),
      rowsResult(version),
      utf8String.map(message.ResultBody.SetKeyspace(_)),
      for
        id       <- byteVector
        resultId <- v5Required(version, byteVector)
        metadata <- preparedMetadata
        result   <- rowsMetadata(version)
      yield message.ResultBody.Prepared(id, resultId, metadata, result),
      schemaChange.map(message.ResultBody.SchemaChanged(_))
    )

  /** Any EVENT body: every event type and change name. */
  val eventBody: Gen[message.EventBody] =
    Gen.oneOf[message.EventBody](
      for
        change <- Gen.oneOf(message.TopologyChangeType.values.toIndexedSeq)
        node   <- socketAddress
      yield message.EventBody.TopologyChange(change, node),
      for
        change <- Gen.oneOf(message.StatusChangeType.values.toIndexedSeq)
        node   <- socketAddress
      yield message.EventBody.StatusChange(change, node),
      schemaChange.map(message.EventBody.SchemaChanged(_))
    )

  /** Write types: every listed name, or a name that is not listed. */
  val writeType: Gen[message.WriteType] =
    Gen.oneOf[message.WriteType](
      Gen.oneOf[message.WriteType](
        Seq(
          message.WriteType.Simple,
          message.WriteType.Batch,
          message.WriteType.UnloggedBatch,
          message.WriteType.Counter,
          message.WriteType.BatchLog,
          message.WriteType.Cas,
          message.WriteType.View,
          message.WriteType.Cdc
        )
      ),
      utf8String
        .suchThat(name =>
          message.WriteType.fromName(name) match
            case message.WriteType.Other(_) => true
            case _                          => false
        )
        .map(message.WriteType.Other(_))
    )

  /** Failure reasons: every listed one, or an unlisted code (codes 0..7 are listed). */
  val failureReason: Gen[message.FailureReason] =
    Gen.oneOf[message.FailureReason](
      Gen.oneOf[message.FailureReason](
        Seq(
          message.FailureReason.Unknown,
          message.FailureReason.ReadTooManyTombstones,
          message.FailureReason.Timeout,
          message.FailureReason.IncompatibleSchema,
          message.FailureReason.ReadSize,
          message.FailureReason.NodeDown,
          message.FailureReason.IndexNotAvailable,
          message.FailureReason.ReadTooManyIndexes
        )
      ),
      Gen.choose(8, 0xffff).map(message.FailureReason.Other(_))
    )

  /** A v5 `<reasonmap>`: up to four distinct endpoints, each with a reason. */
  private val reasonMap: Gen[Map[IpAddress, message.FailureReason]] =
    Gen
      .choose(0, 4)
      .flatMap(n => Gen.listOfN(n, Gen.zip(Gen.oneOf(ipv4, ipv6), failureReason)))
      .map(_.toMap)

  /** The `numFailures` and reasons of ReadFailure and WriteFailure for `version`. v4 has a bare
    * count and no reasons; v5 has reasons, and the count is their number.
    */
  private def failures(
      version: ProtocolVersion
  ): Gen[(Int, Map[IpAddress, message.FailureReason])] =
    version match
      case V4 => anyInt.map(n => (n, Map.empty[IpAddress, message.FailureReason]))
      case V5 => reasonMap.map(m => (m.size, m))

  /** WriteTimeout contentions: sent by v5 for a CAS write only, and never by v4. */
  private def contentions(version: ProtocolVersion, wt: message.WriteType): Gen[Option[Int]] =
    (version, wt) match
      case (V5, message.WriteType.Cas) => Gen.choose(0, 0xffff).map(Some(_))
      case _                           => Gen.const(None)

  /** Every ErrorKind case that exists in `version`, and Unknown with codes that no case covers. */
  def errorKind(version: ProtocolVersion): Gen[message.ErrorKind] =
    Gen.frequency[message.ErrorKind](
      4 -> Gen.oneOf[message.ErrorKind](
        Seq(
          message.ErrorKind.ServerError,
          message.ErrorKind.ProtocolError,
          message.ErrorKind.AuthenticationError,
          message.ErrorKind.Overloaded,
          message.ErrorKind.IsBootstrapping,
          message.ErrorKind.TruncateError,
          message.ErrorKind.SyntaxError,
          message.ErrorKind.Unauthorized,
          message.ErrorKind.Invalid,
          message.ErrorKind.ConfigError,
          message.ErrorKind.CdcWriteFailure
        )
      ),
      1 -> (for
        cl       <- consistency
        required <- anyInt
        alive    <- anyInt
      yield message.ErrorKind.Unavailable(cl, required, alive)),
      1 -> (for
        cl       <- consistency
        received <- anyInt
        blockFor <- anyInt
        wt       <- writeType
        extra    <- contentions(version, wt)
      yield message.ErrorKind.WriteTimeout(cl, received, blockFor, wt, extra)),
      1 -> (for
        cl       <- consistency
        received <- anyInt
        blockFor <- anyInt
        present  <- Gen.oneOf(true, false)
      yield message.ErrorKind.ReadTimeout(cl, received, blockFor, present)),
      1 -> (for
        cl       <- consistency
        received <- anyInt
        blockFor <- anyInt
        counted  <- failures(version)
        present  <- Gen.oneOf(true, false)
      yield message.ErrorKind.ReadFailure(
        cl,
        received,
        blockFor,
        counted._1,
        present,
        counted._2
      )),
      1 -> (for
        keyspace <- utf8String
        function <- utf8String
        argTypes <- few(utf8String)
      yield message.ErrorKind.FunctionFailure(keyspace, function, argTypes)),
      1 -> (for
        cl       <- consistency
        received <- anyInt
        blockFor <- anyInt
        counted  <- failures(version)
        wt       <- writeType
      yield message.ErrorKind.WriteFailure(cl, received, blockFor, counted._1, wt, counted._2)),
      1 -> (for
        cl       <- consistency
        received <- anyInt
        blockFor <- anyInt
      yield message.ErrorKind.CasWriteUnknown(cl, received, blockFor)),
      1 -> (for
        keyspace <- utf8String
        table    <- utf8String
      yield message.ErrorKind.AlreadyExists(keyspace, table)),
      1 -> byteVector.map(message.ErrorKind.Unprepared(_)),
      2 -> (for
        code    <- anyInt.suchThat(!listedErrorCodes.contains(_))
        details <- byteVector
      yield message.ErrorKind.Unknown(code, details))
    )

  /** ERROR body for `version` with any kind and message. */
  def errorBody(version: ProtocolVersion): Gen[message.ErrorBody] =
    for
      kind <- errorKind(version)
      text <- utf8String
    yield message.ErrorBody(kind, text)

  /** Error codes that have their own ErrorKind case. */
  val listedErrorCodes: Set[Int] = Set(
    0x0000, 0x000a, 0x0100, 0x1000, 0x1001, 0x1002, 0x1003, 0x1100, 0x1200, 0x1300, 0x1400, 0x1500,
    0x1600, 0x1700, 0x2000, 0x2100, 0x2200, 0x2300, 0x2400, 0x2500
  )

  /** Any BATCH statement: text or prepared id, with bound values. */
  val batchQuery: Gen[message.BatchQuery] =
    for
      statement <- Gen.oneOf[message.BatchStatement](
        utf8String.map(message.BatchStatement.Text(_)),
        byteVector.map(message.BatchStatement.Prepared(_))
      )
      values <- few(value)
    yield message.BatchQuery(statement, values)

  /** Any request for `version`, with every opcode. */
  def request(version: ProtocolVersion): Gen[message.Request] =
    Gen.oneOf[message.Request](
      Gen.mapOf(Gen.zip(utf8String, utf8String)).map(message.Request.Startup(_)),
      Gen.option(byteVector).map(message.Request.AuthResponse(_)),
      Gen.const(message.Request.Options),
      for
        query  <- utf8String
        params <- queryParameters(version)
      yield message.Request.Query(query, params),
      for
        query    <- utf8String
        keyspace <- v5Optional(version, utf8String)
      yield message.Request.Prepare(query, keyspace),
      for
        id       <- byteVector
        resultId <- v5Required(version, byteVector)
        params   <- queryParameters(version)
      yield message.Request.Execute(id, resultId, params),
      for
        batchType <- Gen.oneOf(message.BatchType.values.toIndexedSeq)
        queries   <- few(batchQuery)
        cl        <- consistency
        serial    <- Gen.option(consistency)
        ts        <- Gen.option(anyLong)
        keyspace  <- v5Optional(version, utf8String)
        now       <- v5Optional(version, anyInt)
      yield message.Request.Batch(batchType, queries, cl, serial, ts, keyspace, now),
      few(Gen.oneOf(message.EventType.values.toIndexedSeq)).map(message.Request.Register(_))
    )

  /** Any response for `version`, with every opcode and every result, event and error kind. */
  def response(version: ProtocolVersion): Gen[message.Response] =
    Gen.oneOf[message.Response](
      errorBody(version).map(message.Response.Error(_)),
      Gen.const(message.Response.Ready),
      utf8String.map(message.Response.Authenticate(_)),
      Gen
        .mapOf(Gen.zip(utf8String, few(utf8String)))
        .map(message.Response.Supported(_)),
      resultBody(version).map(message.Response.Result(_)),
      eventBody.map(message.Response.Event(_)),
      Gen.option(byteVector).map(message.Response.AuthChallenge(_)),
      Gen.option(byteVector).map(message.Response.AuthSuccess(_))
    )
