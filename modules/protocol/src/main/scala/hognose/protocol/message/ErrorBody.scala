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
import com.comcast.ip4s.IpAddress
import hognose.protocol.{Consistency, ProtocolVersion}
import hognose.protocol.notation.Notation

/** Body of an ERROR response (spec §9): `<code:int><message:string>` followed by details that
  * depend on the code.
  */
final case class ErrorBody(kind: ErrorKind, message: String)

object ErrorBody:
  /** Decodes every code listed in [[ErrorKind]], in both versions. An unlisted code becomes
    * [[ErrorKind.Unknown]] with the bytes after the message kept as-is. Encoding `Unknown` with a
    * code that has its own case fails, so encode and decode always agree.
    *
    * Version differences (see the scaladoc of each case):
    *   - ReadFailure / WriteFailure: v4 writes `numFailures`, v5 writes the `reasons` map instead.
    *   - WriteTimeout: v5 appends `contentions` when the write type is CAS.
    */
  def codec(version: ProtocolVersion): Codec[ErrorBody] = new Codec[ErrorBody]:
    def sizeBound: SizeBound = SizeBound.atLeast(48L)

    def encode(error: ErrorBody): Attempt[BitVector] =
      Wire.concat(
        Notation.int.encode(error.kind.code),
        Notation.string.encode(error.message),
        encodeDetails(version, error.kind)
      )

    def decode(bits: BitVector): Attempt[DecodeResult[ErrorBody]] =
      for
        code    <- Notation.int.decode(bits)
        message <- Notation.string.decode(code.remainder)
        kind    <- decodeDetails(version, code.value, message.remainder)
      yield DecodeResult(ErrorBody(kind.value, message.value), kind.remainder)

  /** Codes that have their own [[ErrorKind]] case. Encoding `Unknown` with one of them fails. */
  private val listedCodes: Set[Int] = Set(
    0x0000, 0x000a, 0x0100, 0x1000, 0x1001, 0x1002, 0x1003, 0x1100, 0x1200, 0x1300, 0x1400, 0x1500,
    0x1600, 0x1700, 0x2000, 0x2100, 0x2200, 0x2300, 0x2400, 0x2500
  )

  /** `[string]` write type name; unlisted names are kept as [[WriteType.Other]]. */
  private val writeTypeCodec: Codec[WriteType] = Notation.string.exmap(
    name => Attempt.successful(WriteType.fromName(name)),
    writeType =>
      writeType match
        case WriteType.Other(name) if !isOtherName(name) =>
          Attempt.failure(
            Err(s"write type $name is a listed name and cannot be encoded as Other")
          )
        case _ => Attempt.successful(WriteType.name(writeType))
  )

  private def isOtherName(name: String): Boolean = WriteType.fromName(name) match
    case WriteType.Other(_) => true
    case _                  => false

  /** Writes the code-specific details that follow the message. */
  private def encodeDetails(version: ProtocolVersion, kind: ErrorKind): Attempt[BitVector] =
    kind match
      case ErrorKind.Unavailable(cl, required, alive) =>
        Wire.concat(
          Notation.consistency.encode(cl),
          Notation.int.encode(required),
          Notation.int.encode(alive)
        )
      case ErrorKind.WriteTimeout(cl, received, blockFor, writeType, contentions) =>
        Wire.concat(
          Notation.consistency.encode(cl),
          Notation.int.encode(received),
          Notation.int.encode(blockFor),
          writeTypeCodec.encode(writeType),
          encodeContentions(version, writeType, contentions)
        )
      case ErrorKind.ReadTimeout(cl, received, blockFor, dataPresent) =>
        Wire.concat(
          Notation.consistency.encode(cl),
          Notation.int.encode(received),
          Notation.int.encode(blockFor),
          Notation.byte.encode(Wire.when(dataPresent, 1))
        )
      case ErrorKind.ReadFailure(cl, received, blockFor, numFailures, dataPresent, reasons) =>
        Wire.concat(
          Notation.consistency.encode(cl),
          Notation.int.encode(received),
          Notation.int.encode(blockFor),
          failures(version).encode((numFailures, reasons)),
          Notation.byte.encode(Wire.when(dataPresent, 1))
        )
      case ErrorKind.FunctionFailure(keyspace, function, argTypes) =>
        Wire.concat(
          Notation.string.encode(keyspace),
          Notation.string.encode(function),
          Notation.stringList.encode(argTypes)
        )
      case ErrorKind.WriteFailure(cl, received, blockFor, numFailures, writeType, reasons) =>
        Wire.concat(
          Notation.consistency.encode(cl),
          Notation.int.encode(received),
          Notation.int.encode(blockFor),
          failures(version).encode((numFailures, reasons)),
          writeTypeCodec.encode(writeType)
        )
      case ErrorKind.CasWriteUnknown(cl, received, blockFor) =>
        Wire.concat(
          Notation.consistency.encode(cl),
          Notation.int.encode(received),
          Notation.int.encode(blockFor)
        )
      case ErrorKind.AlreadyExists(keyspace, table) =>
        Wire.concat(Notation.string.encode(keyspace), Notation.string.encode(table))
      case ErrorKind.Unprepared(id)         => Notation.shortBytes.encode(id)
      case ErrorKind.Unknown(code, details) =>
        if listedCodes.contains(code) then
          Attempt.failure(
            Err(
              s"error code 0x${code.toHexString} has its own case and cannot be encoded as Unknown"
            )
          )
        else Attempt.successful(details.bits)
      case _ => Attempt.successful(BitVector.empty)

  /** `<contentions:short>` of a WriteTimeout: v5 only, and only for a CAS write. */
  private def encodeContentions(
      version: ProtocolVersion,
      writeType: WriteType,
      contentions: Option[Int]
  ): Attempt[BitVector] =
    (version, writeType, contentions) match
      case (ProtocolVersion.V4, _, Some(_)) =>
        Attempt.failure(Err("WriteTimeout contentions require protocol v5"))
      case (ProtocolVersion.V4, _, None)                    => Attempt.successful(BitVector.empty)
      case (ProtocolVersion.V5, WriteType.Cas, Some(count)) => Notation.short.encode(count)
      case (ProtocolVersion.V5, WriteType.Cas, None)        =>
        Attempt.failure(Err("WriteTimeout with a CAS write type needs contentions in protocol v5"))
      case (ProtocolVersion.V5, _, Some(_)) =>
        Attempt.failure(Err("WriteTimeout contentions are only sent for a CAS write type"))
      case (ProtocolVersion.V5, _, None) => Attempt.successful(BitVector.empty)

  /** `numFailures` and the reasons of ReadFailure and WriteFailure. v4 writes `[int]` numFailures
    * and no reasons; v5 writes the `<reasonmap>` and takes numFailures from it.
    */
  private def failures(version: ProtocolVersion): Codec[(Int, Map[IpAddress, FailureReason])] =
    new Codec[(Int, Map[IpAddress, FailureReason])]:
      def sizeBound: SizeBound = SizeBound.atLeast(32L)

      def encode(value: (Int, Map[IpAddress, FailureReason])): Attempt[BitVector] =
        val (numFailures, reasons) = value
        version match
          case ProtocolVersion.V4 =>
            if reasons.nonEmpty then
              Attempt.failure(Err("failure reasons require protocol v5; v4 sends only a count"))
            else Notation.int.encode(numFailures)
          case ProtocolVersion.V5 =>
            if numFailures != reasons.size then
              Attempt.failure(
                Err(
                  s"numFailures $numFailures must equal the ${reasons.size} failure reasons in protocol v5"
                )
              )
            else reasonMap.encode(reasons)

      def decode(bits: BitVector): Attempt[DecodeResult[(Int, Map[IpAddress, FailureReason])]] =
        version match
          case ProtocolVersion.V4 =>
            Notation.int.decode(bits).map(_.map(n => (n, Map.empty[IpAddress, FailureReason])))
          case ProtocolVersion.V5 =>
            reasonMap.decode(bits).map(_.map(m => (m.size, m)))

  /** `<reasonmap>`: `[int]` n, then n pairs of `<endpoint:inetaddr><failurecode:short>`. Endpoints
    * must be distinct, so that the map has exactly n entries.
    */
  private val reasonMap: Codec[Map[IpAddress, FailureReason]] =
    new Codec[Map[IpAddress, FailureReason]]:
      def sizeBound: SizeBound = SizeBound.atLeast(32L)

      def encode(reasons: Map[IpAddress, FailureReason]): Attempt[BitVector] =
        reasons.collectFirst {
          case (ip, FailureReason.Other(code)) if isListedReason(code) =>
            (ip, code)
        } match
          case Some((ip, code)) =>
            Attempt.failure(
              Err(
                s"failure code 0x${code.toHexString} from $ip has its own FailureReason and cannot be encoded as Other"
              )
            )
          case None =>
            Wire.concat(
              Notation.int.encode(reasons.size),
              Wire.concatAll(reasons.toList.map { case (ip, reason) =>
                Wire.concat(
                  Notation.inetAddr.encode(ip),
                  Notation.short.encode(FailureReason.code(reason))
                )
              })
            )

      def decode(bits: BitVector): Attempt[DecodeResult[Map[IpAddress, FailureReason]]] =
        for
          count   <- Wire.count("failure reason").decode(bits)
          entries <- Wire.decodeN(count.value, count.remainder) { rest =>
            for
              ip   <- Notation.inetAddr.decode(rest)
              code <- Notation.short.decode(ip.remainder)
            yield DecodeResult(ip.value -> FailureReason.fromCode(code.value), code.remainder)
          }
          reasons <-
            if entries.value.map(_._1).distinct.size != entries.value.size then
              Attempt.failure(Err("reasonmap lists the same endpoint twice"))
            else Attempt.successful(entries.value.toMap)
        yield DecodeResult(reasons, entries.remainder)

  /** Whether `code` names a [[FailureReason]] case, so that `Other` must not carry it. */
  private def isListedReason(code: Int): Boolean = FailureReason.fromCode(code) match
    case FailureReason.Other(_) => false
    case _                      => true

  /** Reads the details selected by `code`. Codes outside [[listedCodes]] keep the rest of the body
    * as `details`.
    */
  private def decodeDetails(
      version: ProtocolVersion,
      code: Int,
      bits: BitVector
  ): Attempt[DecodeResult[ErrorKind]] =
    def plain(kind: ErrorKind): Attempt[DecodeResult[ErrorKind]] =
      Attempt.successful(DecodeResult(kind, bits))
    def read[A](codec: Codec[A])(build: A => ErrorKind): Attempt[DecodeResult[ErrorKind]] =
      codec.decode(bits).map(_.map(build))
    val consistencyCount =
      Notation.consistency.flatZip(_ => Notation.int).flatZip(_ => Notation.int)
    code match
      case 0x0000 => plain(ErrorKind.ServerError)
      case 0x000a => plain(ErrorKind.ProtocolError)
      case 0x0100 => plain(ErrorKind.AuthenticationError)
      case 0x1000 =>
        read(consistencyCount) { case ((cl, required), alive) =>
          ErrorKind.Unavailable(cl, required, alive)
        }
      case 0x1001 => plain(ErrorKind.Overloaded)
      case 0x1002 => plain(ErrorKind.IsBootstrapping)
      case 0x1003 => plain(ErrorKind.TruncateError)
      case 0x1100 => decodeWriteTimeout(version, bits)
      case 0x1200 =>
        read(
          Notation.consistency
            .flatZip(_ => Notation.int)
            .flatZip(_ => Notation.int)
            .flatZip(_ => Notation.byte)
        ) { case (((cl, received), blockFor), present) =>
          ErrorKind.ReadTimeout(cl, received, blockFor, present != 0)
        }
      case 0x1300 =>
        read(
          Notation.consistency
            .flatZip(_ => Notation.int)
            .flatZip(_ => Notation.int)
            .flatZip(_ => failures(version))
            .flatZip(_ => Notation.byte)
        ) { case ((((cl, received), blockFor), (numFailures, reasons)), present) =>
          ErrorKind.ReadFailure(cl, received, blockFor, numFailures, present != 0, reasons)
        }
      case 0x1400 =>
        read(Notation.string.flatZip(_ => Notation.string).flatZip(_ => Notation.stringList)) {
          case ((keyspace, function), argTypes) =>
            ErrorKind.FunctionFailure(keyspace, function, argTypes)
        }
      case 0x1500 =>
        read(
          Notation.consistency
            .flatZip(_ => Notation.int)
            .flatZip(_ => Notation.int)
            .flatZip(_ => failures(version))
            .flatZip(_ => writeTypeCodec)
        ) { case ((((cl, received), blockFor), (numFailures, reasons)), wt) =>
          ErrorKind.WriteFailure(cl, received, blockFor, numFailures, wt, reasons)
        }
      case 0x1600 => plain(ErrorKind.CdcWriteFailure)
      case 0x1700 =>
        read(consistencyCount) { case ((cl, received), blockFor) =>
          ErrorKind.CasWriteUnknown(cl, received, blockFor)
        }
      case 0x2000 => plain(ErrorKind.SyntaxError)
      case 0x2100 => plain(ErrorKind.Unauthorized)
      case 0x2200 => plain(ErrorKind.Invalid)
      case 0x2300 => plain(ErrorKind.ConfigError)
      case 0x2400 =>
        read(Notation.string.flatZip(_ => Notation.string)) { case (keyspace, table) =>
          ErrorKind.AlreadyExists(keyspace, table)
        }
      case 0x2500 => read(Notation.shortBytes)(ErrorKind.Unprepared(_))
      case _      => read(C.bytes)(ErrorKind.Unknown(code, _))

  /** `<cl><received><blockfor><writeType>`, then `<contentions:short>` in v5 when the write type is
    * CAS.
    */
  private def decodeWriteTimeout(
      version: ProtocolVersion,
      bits: BitVector
  ): Attempt[DecodeResult[ErrorKind]] =
    for
      cl          <- Notation.consistency.decode(bits)
      received    <- Notation.int.decode(cl.remainder)
      blockFor    <- Notation.int.decode(received.remainder)
      writeType   <- writeTypeCodec.decode(blockFor.remainder)
      contentions <- Wire.optionalWhen(
        version == ProtocolVersion.V5 && writeType.value == WriteType.Cas,
        Notation.short,
        writeType.remainder
      )
    yield DecodeResult[ErrorKind](
      ErrorKind.WriteTimeout(
        cl.value,
        received.value,
        blockFor.value,
        writeType.value,
        contentions.value
      ),
      contentions.remainder
    )

/** Error code and its code-specific details. */
enum ErrorKind(val code: Int):
  case ServerError         extends ErrorKind(0x0000)
  case ProtocolError       extends ErrorKind(0x000a)
  case AuthenticationError extends ErrorKind(0x0100)

  /** `<cl:consistency><required:int><alive:int>` */
  case Unavailable(consistency: Consistency, required: Int, alive: Int) extends ErrorKind(0x1000)

  case Overloaded      extends ErrorKind(0x1001)
  case IsBootstrapping extends ErrorKind(0x1002)
  case TruncateError   extends ErrorKind(0x1003)

  /** v4: `<cl:consistency><received:int><blockfor:int><writeType:string>`. v5 appends
    * `<contentions:short>` when `writeType` is [[WriteType.Cas]], and only then.
    *
    * @param contentions
    *   v5 CAS only: how many Paxos contentions the coordinator saw. Encoding fails when it is
    *   defined in v4, defined for a non-CAS write in v5, or missing for a CAS write in v5.
    */
  case WriteTimeout(
      consistency: Consistency,
      received: Int,
      blockFor: Int,
      writeType: WriteType,
      contentions: Option[Int] = None
  ) extends ErrorKind(0x1100)

  /** `<cl:consistency><received:int><blockfor:int><data_present:byte>` */
  case ReadTimeout(consistency: Consistency, received: Int, blockFor: Int, dataPresent: Boolean)
      extends ErrorKind(0x1200)

  /** v4: `<cl:consistency><received:int><blockfor:int><numfailures:int><data_present:byte>`. v5:
    * `<cl:consistency><received:int><blockfor:int><reasonmap><data_present:byte>`.
    *
    * `<reasonmap>` is an `[int]` n followed by n pairs of `<endpoint:inetaddr><failurecode:short>`.
    * In v4 `reasons` is always empty, and encoding a non-empty one fails. In v5 `numFailures` is
    * always `reasons.size`, and encoding any other count fails.
    */
  case ReadFailure(
      consistency: Consistency,
      received: Int,
      blockFor: Int,
      numFailures: Int,
      dataPresent: Boolean,
      reasons: Map[IpAddress, FailureReason] = Map.empty
  ) extends ErrorKind(0x1300)

  /** `<keyspace:string><function:string><arg_types:string list>` */
  case FunctionFailure(keyspace: String, function: String, argTypes: List[String])
      extends ErrorKind(0x1400)

  /** v4: `<cl:consistency><received:int><blockfor:int><numfailures:int><writeType:string>`. v5:
    * `<cl:consistency><received:int><blockfor:int><reasonmap><writeType:string>`. `numFailures` and
    * `reasons` follow the same rules as in [[ReadFailure]].
    */
  case WriteFailure(
      consistency: Consistency,
      received: Int,
      blockFor: Int,
      numFailures: Int,
      writeType: WriteType,
      reasons: Map[IpAddress, FailureReason] = Map.empty
  ) extends ErrorKind(0x1500)

  /** A write to a CDC-enabled table was rejected because the CDC space is full. No details. */
  case CdcWriteFailure extends ErrorKind(0x1600)

  /** `<cl:consistency><received:int><blockfor:int>`: the outcome of a CAS write is unknown. */
  case CasWriteUnknown(consistency: Consistency, received: Int, blockFor: Int)
      extends ErrorKind(0x1700)

  case SyntaxError  extends ErrorKind(0x2000)
  case Unauthorized extends ErrorKind(0x2100)
  case Invalid      extends ErrorKind(0x2200)
  case ConfigError  extends ErrorKind(0x2300)

  /** `<ks:string><table:string>`; `table` is empty when a keyspace already exists. */
  case AlreadyExists(keyspace: String, table: String) extends ErrorKind(0x2400)

  /** `<id:short bytes>`: the prepared statement id the server does not know. */
  case Unprepared(id: ByteVector) extends ErrorKind(0x2500)

  /** A code not listed above, with its undecoded details. */
  case Unknown(errorCode: Int, details: ByteVector) extends ErrorKind(errorCode)

/** `<writeType>` of WriteTimeout and WriteFailure, written as its name. */
enum WriteType:
  case Simple, Batch, UnloggedBatch, Counter, BatchLog, Cas, View, Cdc

  /** A name not listed in the spec, kept verbatim. */
  case Other(name: String)

object WriteType:
  /** `SIMPLE`, `BATCH`, `UNLOGGED_BATCH`, `COUNTER`, `BATCH_LOG`, `CAS`, `VIEW`, `CDC`, or the
    * verbatim name for [[Other]].
    */
  def name(writeType: WriteType): String = writeType match
    case Simple          => "SIMPLE"
    case Batch           => "BATCH"
    case UnloggedBatch   => "UNLOGGED_BATCH"
    case Counter         => "COUNTER"
    case BatchLog        => "BATCH_LOG"
    case Cas             => "CAS"
    case View            => "VIEW"
    case Cdc             => "CDC"
    case Other(verbatim) => verbatim

  /** Inverse of [[name]]; any unlisted name becomes [[Other]]. */
  def fromName(name: String): WriteType = name match
    case "SIMPLE"         => Simple
    case "BATCH"          => Batch
    case "UNLOGGED_BATCH" => UnloggedBatch
    case "COUNTER"        => Counter
    case "BATCH_LOG"      => BatchLog
    case "CAS"            => Cas
    case "VIEW"           => View
    case "CDC"            => Cdc
    case other            => Other(other)

/** Why one replica failed, from the v5 `<reasonmap>` of ReadFailure and WriteFailure. */
enum FailureReason:
  case Unknown, ReadTooManyTombstones, Timeout, IncompatibleSchema, ReadSize, NodeDown,
    IndexNotAvailable, ReadTooManyIndexes

  /** A code not listed above, kept verbatim. Encoding `Other` with a listed code fails, so encode
    * and decode always agree.
    */
  case Other(failureCode: Int)

object FailureReason:
  /** `UNKNOWN` 0x0000, `READ_TOO_MANY_TOMBSTONES` 0x0001, `TIMEOUT` 0x0002, `INCOMPATIBLE_SCHEMA`
    * 0x0003, `READ_SIZE` 0x0004, `NODE_DOWN` 0x0005, `INDEX_NOT_AVAILABLE` 0x0006,
    * `READ_TOO_MANY_INDEXES` 0x0007, or the verbatim code for [[Other]].
    */
  def code(reason: FailureReason): Int = reason match
    case FailureReason.Unknown               => 0x0000
    case FailureReason.ReadTooManyTombstones => 0x0001
    case FailureReason.Timeout               => 0x0002
    case FailureReason.IncompatibleSchema    => 0x0003
    case FailureReason.ReadSize              => 0x0004
    case FailureReason.NodeDown              => 0x0005
    case FailureReason.IndexNotAvailable     => 0x0006
    case FailureReason.ReadTooManyIndexes    => 0x0007
    case FailureReason.Other(failureCode)    => failureCode

  /** Inverse of [[code]]; any unlisted code becomes [[Other]]. */
  def fromCode(code: Int): FailureReason = code match
    case 0x0000 => FailureReason.Unknown
    case 0x0001 => FailureReason.ReadTooManyTombstones
    case 0x0002 => FailureReason.Timeout
    case 0x0003 => FailureReason.IncompatibleSchema
    case 0x0004 => FailureReason.ReadSize
    case 0x0005 => FailureReason.NodeDown
    case 0x0006 => FailureReason.IndexNotAvailable
    case 0x0007 => FailureReason.ReadTooManyIndexes
    case other  => FailureReason.Other(other)
