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

package hognose.cql.codec

import cats.syntax.all.*
import com.comcast.ip4s.IpAddress
import scodec.{Attempt, DecodeResult, Err, SizeBound}
import scodec.bits.{BitVector, ByteVector}
import hognose.cql.{Codec, UdtFields, ValueCodec}
import hognose.protocol.Value
import hognose.protocol.types.{CqlCodecs, CqlDuration, DataType}

import java.nio.ByteBuffer
import java.time.{Instant, LocalDate, LocalTime}
import java.util.UUID
import scala.annotation.tailrec
import scala.collection.mutable

/** Codecs for every CQL type, named after the type: `import hognose.cql.codec.all.*`.
  *
  * All of them reject null; use `.opt` for nullable columns.
  */
object all:
  val ascii: ValueCodec[String] = ValueCodec(DataType.Ascii, CqlCodecs.ascii)

  val text: ValueCodec[String] =
    ValueCodec.withFastDecode(DataType.Varchar, CqlCodecs.text) { (bytes, slow) =>
      bytes.decodeUtf8 match
        case Right(string) => Right(string)
        case Left(_)       => slow(bytes)
    }

  val varchar: ValueCodec[String] = text

  val blob: ValueCodec[ByteVector] =
    ValueCodec.withFastDecode(DataType.Blob, CqlCodecs.blob)((bytes, _) => Right(bytes))

  val boolean: ValueCodec[Boolean] =
    ValueCodec.ofSize(DataType.Boolean, CqlCodecs.boolean, 1)((b, at) => Some(b.get(at) != 0))

  val tinyint: ValueCodec[Byte] =
    ValueCodec.ofSize(DataType.Tinyint, CqlCodecs.tinyint, 1)((b, at) => Some(b.get(at)))

  val smallint: ValueCodec[Short] =
    ValueCodec.ofSize(DataType.Smallint, CqlCodecs.smallint, 2)((b, at) => Some(b.getShort(at)))

  val int: ValueCodec[Int] =
    ValueCodec.ofSize(DataType.Int, CqlCodecs.int, 4)((b, at) => Some(b.getInt(at)))

  val bigint: ValueCodec[Long] =
    ValueCodec.ofSize(DataType.Bigint, CqlCodecs.bigint, 8)((b, at) => Some(b.getLong(at)))

  val counter: ValueCodec[Long] =
    ValueCodec.ofSize(DataType.Counter, CqlCodecs.counter, 8)((b, at) => Some(b.getLong(at)))

  val float: ValueCodec[Float] =
    ValueCodec.ofSize(DataType.Float, CqlCodecs.float, 4)((b, at) => Some(b.getFloat(at)))

  val double: ValueCodec[Double] =
    ValueCodec.ofSize(DataType.Double, CqlCodecs.double, 8)((b, at) => Some(b.getDouble(at)))

  val varint: ValueCodec[BigInt]      = ValueCodec(DataType.Varint, CqlCodecs.varint)
  val decimal: ValueCodec[BigDecimal] = ValueCodec(DataType.Decimal, CqlCodecs.decimal)

  val uuid: ValueCodec[UUID] =
    ValueCodec.ofSize(DataType.Uuid, CqlCodecs.uuid, 16)((b, at) => Some(uuidAt(b, at)))

  val timeuuid: ValueCodec[UUID] =
    ValueCodec.ofSize(DataType.Timeuuid, CqlCodecs.timeuuid, 16)((b, at) =>
      Some(uuidAt(b, at)).filter(_.version == 1)
    )

  val inet: ValueCodec[IpAddress] = ValueCodec(DataType.Inet, CqlCodecs.inet)

  val timestamp: ValueCodec[Instant] =
    ValueCodec.ofSize(DataType.Timestamp, CqlCodecs.timestamp, 8)((b, at) =>
      Some(Instant.ofEpochMilli(b.getLong(at)))
    )

  val date: ValueCodec[LocalDate]       = ValueCodec(DataType.Date, CqlCodecs.date)
  val time: ValueCodec[LocalTime]       = ValueCodec(DataType.Time, CqlCodecs.time)
  val duration: ValueCodec[CqlDuration] = ValueCodec(DataType.Duration, CqlCodecs.duration)

  private def uuidAt(buffer: ByteBuffer, at: Int): UUID =
    new UUID(buffer.getLong(at), buffer.getLong(at + 8))

  /** The elements of the collection `bytes`: each a `[bytes]` cell, read as `codec` does. */
  private final class Elements[A](codec: ValueCodec[A], bytes: ByteVector, buffer: ByteBuffer):
    private val fixed = codec.fixed

    /** The element whose `length` bytes start at `at`; None when it does not decode. */
    def read(at: Int, length: Int): Option[A] = fixed match
      case Some(ValueCodec.Fixed(size, read)) if size == length => read.at(buffer, at)
      case _                                                    =>
        codec.decodeValue(Some(bytes.slice(at.toLong, at.toLong + length))).toOption

  /** The length of the cell at `at`; -1 when it is null or cut short. */
  private def lengthAt(buffer: ByteBuffer, at: Int): Int =
    val left = buffer.limit - at - 4
    if left < 0 then -1
    else
      val length = buffer.getInt(at)
      if length > left then -1 else length

  /** The fast decoding of a list or a set: `[int]` n, then n cells. Anything else goes to `slow`.
    */
  private def readElements[A, C](element: ValueCodec[A], builder: => mutable.Builder[A, C])(
      bytes: ByteVector,
      slow: ByteVector => Either[String, C]
  ): Either[String, C] =
    val buffer   = bytes.toByteBuffer
    val elements = Elements(element, bytes, buffer)
    val result   = builder
    @tailrec
    def loop(left: Int, at: Int): Either[String, C] =
      if left == 0 then if at == buffer.limit then Right(result.result()) else slow(bytes)
      else
        val length = lengthAt(buffer, at)
        if length < 0 then slow(bytes)
        else
          elements.read(at + 4, length) match
            case None    => slow(bytes)
            case Some(a) =>
              result.addOne(a): Unit
              loop(left - 1, at + 4 + length)
    if buffer.limit < 4 then slow(bytes) else loop(buffer.getInt(0), 4)

  /** The fast decoding of a map: `[int]` n, then n pairs of cells. Anything else goes to `slow`. */
  private def readEntries[K, V](key: ValueCodec[K], value: ValueCodec[V])(
      bytes: ByteVector,
      slow: ByteVector => Either[String, Map[K, V]]
  ): Either[String, Map[K, V]] =
    val buffer = bytes.toByteBuffer
    val keys   = Elements(key, bytes, buffer)
    val values = Elements(value, bytes, buffer)
    val result = Map.newBuilder[K, V]
    @tailrec
    def loop(left: Int, at: Int): Either[String, Map[K, V]] =
      if left == 0 then if at == buffer.limit then Right(result.result()) else slow(bytes)
      else
        val keyLength   = lengthAt(buffer, at)
        val second      = at + 4 + keyLength
        val valueLength = if keyLength < 0 then -1 else lengthAt(buffer, second)
        if valueLength < 0 then slow(bytes)
        else
          keys.read(at + 4, keyLength) match
            case None    => slow(bytes)
            case Some(k) =>
              values.read(second + 4, valueLength) match
                case None    => slow(bytes)
                case Some(v) =>
                  result.addOne(k -> v): Unit
                  loop(left - 1, second + 4 + valueLength)
    if buffer.limit < 4 then slow(bytes) else loop(buffer.getInt(0), 4)

  /** `list<element>`. A null element (e.g. `None` from `element.opt`) fails to encode. */
  def list[A](element: ValueCodec[A]): ValueCodec[List[A]] =
    ValueCodec.withFastDecode(
      DataType.List(element.dataType),
      CqlCodecs.list(asElement(element, "list element"))
    )(readElements(element, List.newBuilder[A]))

  /** `set<element>`, same rules as [[list]]. */
  def set[A](element: ValueCodec[A]): ValueCodec[Set[A]] =
    ValueCodec.withFastDecode(
      DataType.Set(element.dataType),
      CqlCodecs.set(asElement(element, "set element"))
    )(readElements(element, Set.newBuilder[A]))

  /** `map<key, value>`. Null keys and values fail to encode. */
  def map[K, V](key: ValueCodec[K], value: ValueCodec[V]): ValueCodec[Map[K, V]] =
    ValueCodec.withFastDecode(
      DataType.Map(key.dataType, value.dataType),
      CqlCodecs.map(asElement(key, "map key"), asElement(value, "map value"))
    )(readEntries(key, value))

  /** `vector<element, dimension>` (Cassandra 5.0). Exactly `dimension` non-null elements; elements
    * of a fixed-size type are written without length prefixes (see `CqlCodecs.vector`).
    */
  def vector[A](element: ValueCodec[A], dimension: Int): ValueCodec[List[A]] =
    ValueCodec(
      DataType.Vector(element.dataType, dimension),
      CqlCodecs.vector(
        asElement(element, "vector element"),
        dimension,
        DataType.valueLengthIfFixed(element.dataType)
      )
    )

  /** `tuple<...>` with one component per column of `components`, usually built with `*:`, e.g.
    * `tuple(int *: text.opt)`. A null component is an empty one; an unset component fails to
    * encode. A value with a different number of components fails to decode.
    */
  def tuple[A](components: Codec[A]): ValueCodec[A] =
    ValueCodec(
      DataType.Tuple(components.types),
      componentsBody(
        components,
        index => s"tuple component $index",
        cells =>
          if cells.size == components.length then Right(cells)
          else Left(s"tuple has ${cells.size} components, expected ${components.length}")
      )
    )

  /** One field of a UDT: its name as Cassandra stores it (unquoted names are lower case) and its
    * codec. Combine fields with `*:`.
    */
  def field[A](name: String, codec: ValueCodec[A]): UdtFields[A] = UdtFields(List(name), codec)

  /** The user-defined type `keyspace.name`, e.g.
    * `udt("shop", "address")(field("street", text) *: field("zip", int.opt)).to[Address]`.
    *
    * Fields are written in the order given, which must be the order of the type's first fields on
    * the server (typecheck verifies it). The server may have more fields after them: Cassandra only
    * appends fields (`ALTER TYPE ADD`), so the codec keeps working. Such fields are ignored on
    * decode and left null on encode. A value with fewer components than the codec has fields, as
    * written before fields were added, decodes the missing fields as null cells.
    *
    * As in [[tuple]], a null field is an empty component and an unset field fails to encode.
    */
  def udt[A](keyspace: String, name: String)(fields: UdtFields[A]): ValueCodec[A] =
    val count = fields.codec.length
    ValueCodec(
      DataType.Udt(keyspace, name, fields.names.zip(fields.codec.types)),
      componentsBody(
        fields.codec,
        index => fields.names.lift(index).fold(s"field at index $index")(field => s"field $field"),
        cells => Right(cells.take(count) ++ List.fill(count - cells.size)(None))
      )
    )

  /** A collection element as a scodec codec over its bytes. Null and unset elements fail to encode,
    * and the element must consume its whole cell.
    */
  private[cql] def asElement[A](codec: ValueCodec[A], role: String): scodec.Codec[A] =
    new scodec.Codec[A]:
      def sizeBound: SizeBound = SizeBound.unknown

      def encode(a: A): Attempt[BitVector] = codec.encodeValue(a) match
        case Right(Value.Present(bytes)) => Attempt.successful(bytes.bits)
        case Right(Value.Null)           => Attempt.failure(Err(s"$role is null"))
        case Right(Value.Unset)          => Attempt.failure(Err(s"$role is unset"))
        case Left(message)               => Attempt.failure(Err(message))

      def decode(bits: BitVector): Attempt[DecodeResult[A]] =
        if bits.size % 8 != 0 then
          Attempt.failure(Err(s"$role is ${bits.size} bits, not a whole number of bytes"))
        else
          codec.decodeValue(Some(bits.bytes)) match
            case Left(message) => Attempt.failure(Err(message))
            case Right(a)      => Attempt.successful(DecodeResult(a, BitVector.empty))

  /** The body of a tuple or UDT: the components of `components` written as the `[bytes]` cells of
    * the value, see [[CqlCodecs.components]]. `label` names a component by its index in messages;
    * `fit` turns the cells read from the wire into exactly one cell per component, or fails.
    */
  private[cql] def componentsBody[A](
      components: Codec[A],
      label: Int => String,
      fit: List[Option[ByteVector]] => Either[String, List[Option[ByteVector]]]
  ): scodec.Codec[A] =
    new scodec.Codec[A]:
      def sizeBound: SizeBound = SizeBound.unknown

      def encode(a: A): Attempt[BitVector] = components.encode(a) match
        case Left(error) =>
          Attempt.failure(Err(s"${label(error.offset)} cannot be encoded: ${error.message}"))
        case Right(values) =>
          componentCells(values, label) match
            case Left(message) => Attempt.failure(Err(message))
            case Right(cells)  => CqlCodecs.components.encode(cells)

      def decode(bits: BitVector): Attempt[DecodeResult[A]] =
        CqlCodecs.components.decode(bits).flatMap { case DecodeResult(cells, rest) =>
          fit(cells) match
            case Left(message) => Attempt.failure(Err(message))
            case Right(fitted) =>
              components.decode(0, fitted) match
                case Left(error) =>
                  Attempt.failure(
                    Err(s"${label(error.offset)} cannot be decoded: ${error.message}")
                  )
                case Right(a) => Attempt.successful(DecodeResult(a, rest))
        }

  /** One cell per component: a present value is its bytes, a null is an empty cell, and an unset
    * component is an error.
    */
  private def componentCells(
      values: List[Value],
      label: Int => String
  ): Either[String, List[Option[ByteVector]]] =
    values.zipWithIndex.traverse { case (value, index) =>
      value match
        case Value.Present(bytes) => Right(Some(bytes))
        case Value.Null           => Right(None)
        case Value.Unset          => Left(s"${label(index)} is unset")
    }
