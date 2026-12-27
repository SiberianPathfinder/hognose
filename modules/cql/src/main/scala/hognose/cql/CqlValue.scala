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

package hognose.cql

import cats.syntax.all.*
import com.comcast.ip4s.IpAddress
import scodec.bits.ByteVector
import hognose.cql.codec.all
import hognose.protocol.Value
import hognose.protocol.types.{CqlCodecs, CqlDuration, DataType}

import java.time.{Instant, LocalDate, LocalTime, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.UUID

/** A value of any CQL type, for statements whose columns are not known in advance (see
  * [[Session.run]]). A null is `None` wherever a value can be null: in a cell, a tuple component or
  * a UDT field.
  *
  * The cases follow the shape of the value, not its exact type, which the column's `DataType`
  * gives: `ascii` and `text` are `Text`, `bigint` and `counter` are `Bigint`. Elements of a `Set`
  * and entries of a `Map` are in the order the server wrote them (sorted), duplicates kept.
  * [[CqlValue.Raw]] holds the bytes of a custom type, or of a cell that could not be decoded.
  */
enum CqlValue:
  case Text(value: String)
  case Boolean(value: scala.Boolean)
  case Tinyint(value: Byte)
  case Smallint(value: Short)
  case Int(value: scala.Int)
  case Bigint(value: Long)
  case Varint(value: BigInt)
  case Float(value: scala.Float)
  case Double(value: scala.Double)
  case Decimal(value: BigDecimal)
  case Uuid(value: UUID)
  case Timeuuid(value: UUID)
  case Timestamp(value: Instant)
  case Date(value: LocalDate)
  case Time(value: LocalTime)
  case Duration(value: CqlDuration)
  case Blob(value: ByteVector)
  case Inet(value: IpAddress)
  case List(values: scala.List[CqlValue])
  case Set(values: scala.List[CqlValue])
  case Map(entries: scala.List[(CqlValue, CqlValue)])
  case Tuple(components: scala.List[Option[CqlValue]])
  case Udt(fields: scala.List[(String, Option[CqlValue])])
  case Vector(values: scala.List[CqlValue])

  /** The bytes of a value of `dataType`: a custom type, which has no other case, or a cell that
    * failed to decode, with the reason in `error`.
    */
  case Raw(dataType: DataType, bytes: ByteVector, error: Option[String])

  /** The value as a CQL literal, to write into a statement:
    *   - text in single quotes, with `'` doubled; `blob` and `Raw` as `0x` and hex;
    *   - numbers as Scala writes them (`NaN`, `Infinity`, `-Infinity`, `1.0E10`), decimals without
    *     an exponent;
    *   - `timestamp` as `'yyyy-MM-dd HH:mm:ss.SSS+0000'`, `date` as `'yyyy-MM-dd'` and `time` as
    *     `'HH:mm:ss.nnnnnnnnn'`; a timestamp or date outside the years 0 to 9999 as its number (of
    *     milliseconds, or of days from 2^31^ before the epoch), which CQL accepts too;
    *   - `duration` as `1mo2d3ns`, with a leading `-` when negative;
    *   - lists and vectors in `[]`, sets in `{}`, maps as `{k: v}`, tuples in `()`, UDTs as
    *     `{field: value}`, with `null` for a null component or field. A UDT field name is written
    *     as it is when it is a lower-case identifier, otherwise in double quotes.
    */
  def toCql: String = CqlValue.literal(this)

object CqlValue:

  /** A codec of values of `dataType`, which decodes every cell of that type into the case of its
    * shape and encodes values of that case (and [[Raw]] values of the same type, as their bytes). A
    * value of another case fails to encode. Like the codecs of [[codec.all]] it rejects null; use
    * `.opt`.
    */
  def codec(dataType: DataType): ValueCodec[CqlValue] = dataType match
    case DataType.Ascii         => lift(all.ascii)(Text(_)) { case Text(v) => v }
    case DataType.Varchar       => lift(all.text)(Text(_)) { case Text(v) => v }
    case DataType.Blob          => lift(all.blob)(Blob(_)) { case Blob(v) => v }
    case DataType.Boolean       => lift(all.boolean)(Boolean(_)) { case Boolean(v) => v }
    case DataType.Tinyint       => lift(all.tinyint)(Tinyint(_)) { case Tinyint(v) => v }
    case DataType.Smallint      => lift(all.smallint)(Smallint(_)) { case Smallint(v) => v }
    case DataType.Int           => lift(all.int)(Int(_)) { case Int(v) => v }
    case DataType.Bigint        => lift(all.bigint)(Bigint(_)) { case Bigint(v) => v }
    case DataType.Counter       => lift(all.counter)(Bigint(_)) { case Bigint(v) => v }
    case DataType.Varint        => lift(all.varint)(Varint(_)) { case Varint(v) => v }
    case DataType.Float         => lift(all.float)(Float(_)) { case Float(v) => v }
    case DataType.Double        => lift(all.double)(Double(_)) { case Double(v) => v }
    case DataType.Decimal       => lift(all.decimal)(Decimal(_)) { case Decimal(v) => v }
    case DataType.Uuid          => lift(all.uuid)(Uuid(_)) { case Uuid(v) => v }
    case DataType.Timeuuid      => lift(all.timeuuid)(Timeuuid(_)) { case Timeuuid(v) => v }
    case DataType.Inet          => lift(all.inet)(Inet(_)) { case Inet(v) => v }
    case DataType.Timestamp     => lift(all.timestamp)(Timestamp(_)) { case Timestamp(v) => v }
    case DataType.Date          => lift(all.date)(Date(_)) { case Date(v) => v }
    case DataType.Time          => lift(all.time)(Time(_)) { case Time(v) => v }
    case DataType.Duration      => lift(all.duration)(Duration(_)) { case Duration(v) => v }
    case DataType.List(element) =>
      lift(all.list(codec(element)))(List(_)) { case List(vs) => vs }
    case DataType.Set(element) =>
      val elements = CqlCodecs.list(all.asElement(codec(element), "set element"))
      lift(ValueCodec(dataType, elements))(Set(_)) { case Set(vs) => vs }
    case DataType.Map(key, value) =>
      val entries = CqlCodecs.mapEntries(
        all.asElement(codec(key), "map key"),
        all.asElement(codec(value), "map value")
      )
      lift(ValueCodec(dataType, entries))(Map(_)) { case Map(entries) => entries }
    case DataType.Vector(element, dimension) =>
      lift(all.vector(codec(element), dimension))(Vector(_)) { case Vector(vs) => vs }
    case DataType.Tuple(elements) =>
      lift(all.tuple(Components(elements)))(Tuple(_)) { case Tuple(components) => components }
    case DataType.Udt(keyspace, name, fields) =>
      val names = fields.map(_._1)
      val body  = all.udt(keyspace, name)(UdtFields(names, Components(fields.map(_._2))))
      liftEither(body)(values => Udt(names.zip(values))) { case Udt(written) =>
        udtValues(dataType, names, written)
      }
    case DataType.Custom(_) => raw(dataType)

  /** The value of a cell of `dataType`; a cell that does not decode is a [[Raw]] with the error. */
  def decode(dataType: DataType, bytes: ByteVector): CqlValue =
    readerOf(dataType)(bytes)

  /** [[decode]] for many cells of one type: the codec is built once. */
  private[cql] def readerOf(dataType: DataType): ByteVector => CqlValue =
    val read = codec(dataType)
    bytes =>
      read.decodeValue(Some(bytes)) match
        case Right(value) => value
        case Left(error)  => Raw(dataType, bytes, Some(error))

  /** `underlying` for the values of one case: `wrap` makes the case, `unwrap` takes it apart. */
  private def lift[A](underlying: ValueCodec[A])(wrap: A => CqlValue)(
      unwrap: PartialFunction[CqlValue, A]
  ): ValueCodec[CqlValue] =
    liftEither(underlying)(wrap)(unwrap.andThen(Right(_)))

  /** Like [[lift]], but taking a value apart may fail. */
  private def liftEither[A](underlying: ValueCodec[A])(wrap: A => CqlValue)(
      unwrap: PartialFunction[CqlValue, Either[String, A]]
  ): ValueCodec[CqlValue] =
    new ValueCodec[CqlValue]:
      def dataType: DataType = underlying.dataType

      def encodeValue(value: CqlValue): Either[String, Value] = value match
        case Raw(tpe, bytes, _) if tpe == dataType => Right(Value.Present(bytes))
        case other                                 =>
          unwrap.lift(other) match
            case Some(parts) => parts.flatMap(underlying.encodeValue)
            case None        => Left(mismatch(other, dataType))

      def decodeValue(cell: Option[ByteVector]): Either[String, CqlValue] =
        underlying.decodeValue(cell).map(wrap)

  /** A custom type: its bytes as they are, in [[Raw]]. */
  private def raw(tpe: DataType): ValueCodec[CqlValue] = new ValueCodec[CqlValue]:
    def dataType: DataType = tpe

    def encodeValue(value: CqlValue): Either[String, Value] = value match
      case Raw(_, bytes, _) => Right(Value.Present(bytes))
      case other            => Left(mismatch(other, tpe))

    def decodeValue(cell: Option[ByteVector]): Either[String, CqlValue] = cell match
      case Some(bytes) => Right(Raw(tpe, bytes, None))
      case None        =>
        Left(s"the column is null, but a ${DataType.cqlName(tpe)} value cannot be null (use opt)")

  /** The values of a UDT's fields in the order of `names`, from fields given in any order; a field
    * left out is null, a field the type does not have is an error.
    */
  private def udtValues(
      tpe: DataType,
      names: scala.List[String],
      written: scala.List[(String, Option[CqlValue])]
  ): Either[String, scala.List[Option[CqlValue]]] =
    written.map(_._1).find(name => !names.contains(name)) match
      case Some(unknown) => Left(s"${DataType.cqlName(tpe)} has no field $unknown")
      case None          =>
        val byName = written.toMap
        Right(names.map(name => byName.get(name).flatten))

  private def mismatch(value: CqlValue, tpe: DataType): String =
    s"a ${value.productPrefix} value cannot be written as ${DataType.cqlName(tpe)}"

  /** One nullable [[CqlValue]] per type of `types`: the components of a tuple or the fields of a
    * UDT.
    */
  private final class Components(componentTypes: scala.List[DataType])
      extends Codec[scala.List[Option[CqlValue]]]:
    private val codecs: scala.List[ValueCodec[Option[CqlValue]]] =
      componentTypes.map(codec(_).opt)

    val types: scala.List[DataType] = componentTypes

    def encode(values: scala.List[Option[CqlValue]]): Either[Encoder.Error, scala.List[Value]] =
      if values.size != codecs.size then
        Left(Encoder.Error(0, s"expected ${codecs.size} components, got ${values.size}"))
      else
        codecs.zip(values).zipWithIndex.traverse { case ((component, value), index) =>
          component.encodeValue(value).left.map(Encoder.Error(index, _))
        }

    def decode(
        offset: scala.Int,
        cells: scala.List[Option[ByteVector]]
    ): Either[Decoder.Error, scala.List[Option[CqlValue]]] =
      if cells.size != codecs.size then
        Left(
          Decoder.Error(offset, codecs.size, s"expected ${codecs.size} cells, got ${cells.size}")
        )
      else
        codecs.zip(cells).zipWithIndex.traverse { case ((component, cell), index) =>
          component.decodeValue(cell).left.map(Decoder.Error(offset + index, 1, _))
        }

  private val TimestampFormat: DateTimeFormatter =
    DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSZ").withZone(ZoneOffset.UTC)

  private val TimeFormat: DateTimeFormatter = DateTimeFormatter.ofPattern("HH:mm:ss.SSSSSSSSS")

  /** Offset of the Unix epoch in the day count of a `date` value. */
  private val DateEpochOffset: Long = 1L << 31

  private val PlainIdentifier = "[a-z][a-z0-9_]*".r

  private[cql] def literal(value: CqlValue): String = value match
    case Text(v)      => quoted(v)
    case Boolean(v)   => v.toString
    case Tinyint(v)   => v.toString
    case Smallint(v)  => v.toString
    case Int(v)       => v.toString
    case Bigint(v)    => v.toString
    case Varint(v)    => v.toString
    case Float(v)     => v.toString
    case Double(v)    => v.toString
    case Decimal(v)   => v.bigDecimal.toPlainString
    case Uuid(v)      => v.toString
    case Timeuuid(v)  => v.toString
    case Timestamp(v) =>
      val year = v.atOffset(ZoneOffset.UTC).getYear
      if year >= 0 && year <= 9999 then quoted(TimestampFormat.format(v))
      else v.toEpochMilli.toString
    case Date(v) =>
      if v.getYear >= 0 && v.getYear <= 9999 then quoted(v.toString)
      else (v.toEpochDay + DateEpochOffset).toString
    case Time(v)      => quoted(TimeFormat.format(v))
    case Duration(v)  => durationLiteral(v)
    case Blob(v)      => "0x" + v.toHex
    case Inet(v)      => quoted(v.toString)
    case List(values) => values.map(literal).mkString("[", ", ", "]")
    case Set(values)  => values.map(literal).mkString("{", ", ", "}")
    case Map(entries) =>
      entries.map((k, v) => s"${literal(k)}: ${literal(v)}").mkString("{", ", ", "}")
    case Tuple(components) => components.map(nullable).mkString("(", ", ", ")")
    case Udt(fields)       =>
      fields.map((name, v) => s"${identifier(name)}: ${nullable(v)}").mkString("{", ", ", "}")
    case Vector(values)   => values.map(literal).mkString("[", ", ", "]")
    case Raw(_, bytes, _) => "0x" + bytes.toHex

  private def nullable(value: Option[CqlValue]): String = value.fold("null")(literal)

  private def quoted(text: String): String = "'" + text.replace("'", "''") + "'"

  private def identifier(name: String): String =
    if PlainIdentifier.matches(name) then name else "\"" + name.replace("\"", "\"\"") + "\""

  /** `1mo2d3ns`; all components of a duration have the same sign, written once in front. */
  private def durationLiteral(duration: CqlDuration): String =
    val negative = duration.months < 0 || duration.days < 0 || duration.nanoseconds < 0
    val parts    = scala
      .List(
        BigInt(duration.months).abs      -> "mo",
        BigInt(duration.days).abs        -> "d",
        BigInt(duration.nanoseconds).abs -> "ns"
      )
      .collect { case (amount, unit) if amount != 0 => s"$amount$unit" }
    val body = if parts.isEmpty then "0ns" else parts.mkString
    if negative then "-" + body else body
