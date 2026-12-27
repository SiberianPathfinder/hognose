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

import cats.InvariantSemigroupal
import org.typelevel.twiddles.{Iso, TwiddleSyntax}
import scodec.bits.ByteVector
import hognose.protocol.Value
import hognose.protocol.types.DataType

import java.nio.ByteBuffer

/** An [[Encoder]] and a [[Decoder]] over the same columns. Build them from the codecs in
  * [[hognose.cql.codec.all]] with `*:`, `.to[CaseClass]`, [[imap]] and [[opt]].
  */
trait Codec[A] extends Encoder[A] with Decoder[A]:

  override def length: Int = types.length

  def imap[B](f: A => B)(g: B => A): Codec[B] =
    Codec.fuse(super[Encoder].contramap(g), super[Decoder].map(f))

  /** Like [[imap]], but `f` may reject a decoded value. */
  def eimap[B](f: A => Either[String, B])(g: B => A): Codec[B] =
    Codec.fuse(super[Encoder].contramap(g), super[Decoder].emap(f))

  def product[B](that: Codec[B]): Codec[(A, B)] =
    Codec.fuse(super[Encoder].product(that), super[Decoder].product(that))

  /** `None` encodes as [[length]] nulls and is decoded when all cells are null. */
  override def opt: Codec[Option[A]] =
    Codec.fuse(super[Encoder].opt, super[Decoder].opt)

object Codec extends TwiddleSyntax[Codec]:

  given InvariantSemigroupal[Codec] with
    def imap[A, B](fa: Codec[A])(f: A => B)(g: B => A): Codec[B] = fa.imap(f)(g)
    def product[A, B](fa: Codec[A], fb: Codec[B]): Codec[(A, B)] = fa.product(fb)

  /** A codec whose encoding comes from `encoder` and whose decoding comes from `decoder`. */
  private def fuse[A](encoder: Encoder[A], decoder: Decoder[A]): Codec[A] = new Codec[A]:
    val types: List[DataType] = encoder.types
    override val length: Int  = types.length

    def encode(a: A): Either[Encoder.Error, List[Value]] = encoder.encode(a)

    def decode(offset: Int, cells: List[Option[ByteVector]]): Either[Decoder.Error, A] =
      decoder.decode(offset, cells)

    override def decodeAt(
        row: IndexedSeq[Option[ByteVector]],
        offset: Int
    ): Either[Decoder.Error, A] =
      decoder.decodeAt(row, offset)

/** A codec of exactly one CQL value: one bind marker, one column, or one element of a collection,
  * tuple or vector.
  */
trait ValueCodec[A] extends Codec[A]:

  /** The CQL type of the value. */
  def dataType: DataType

  /** Encodes one value. Only codecs made with [[opt]] or [[settable]] produce `Value.Null` or
    * `Value.Unset`.
    */
  def encodeValue(a: A): Either[String, Value]

  /** Decodes one cell; `None` is a null cell, which only codecs made with [[opt]] or [[settable]]
    * accept.
    */
  def decodeValue(cell: Option[ByteVector]): Either[String, A]

  /** How collections read elements of a fixed size without making a cell of each. */
  private[cql] def fixed: Option[ValueCodec.Fixed[A]] = None

  final def types: List[DataType] = List(dataType)

  final override def length: Int = 1

  /** [[encodeValue]], with the error at offset 0. */
  final def encode(a: A): Either[Encoder.Error, List[Value]] =
    encodeValue(a).left.map(message => Encoder.Error(0, message)).map(value => List(value))

  /** [[decodeValue]] of the only cell; any other number of cells is an error. */
  final def decode(offset: Int, cells: List[Option[ByteVector]]): Either[Decoder.Error, A] =
    cells match
      case List(cell) => decodeValue(cell).left.map(message => Decoder.Error(offset, 1, message))
      case _          =>
        Left(Decoder.Error(offset, 1, s"expected exactly one cell, got ${cells.size}"))

  final override def decodeAt(
      row: IndexedSeq[Option[ByteVector]],
      offset: Int
  ): Either[Decoder.Error, A] =
    decodeValue(row(offset)).left.map(message => Decoder.Error(offset, 1, message))

  override def imap[B](f: A => B)(g: B => A): ValueCodec[B] =
    eimap(a => Right(f(a)))(g)

  override def eimap[B](f: A => Either[String, B])(g: B => A): ValueCodec[B] =
    new ValueCodec[B]:
      def dataType: DataType = ValueCodec.this.dataType

      def encodeValue(b: B): Either[String, Value] = ValueCodec.this.encodeValue(g(b))

      def decodeValue(cell: Option[ByteVector]): Either[String, B] =
        ValueCodec.this.decodeValue(cell).flatMap(f)

  /** Maps the value to an isomorphic type, e.g. the tuple of a UDT's fields to a case class. Unlike
    * the `.to` of other codecs, keeps this a [[ValueCodec]], so the result can be a collection
    * element.
    */
  def to[B](using iso: Iso[A, B]): ValueCodec[B] = imap(iso.to)(iso.from)

  /** `None` is null. */
  override def opt: ValueCodec[Option[A]] = new ValueCodec[Option[A]]:
    def dataType: DataType = ValueCodec.this.dataType

    def encodeValue(a: Option[A]): Either[String, Value] = a match
      case Some(value) => ValueCodec.this.encodeValue(value)
      case None        => Right(Value.Null)

    def decodeValue(cell: Option[ByteVector]): Either[String, Option[A]] = cell match
      case None    => Right(None)
      case Some(_) => ValueCodec.this.decodeValue(cell).map(Some(_))

  /** [[Settable.Null]] is null and [[Settable.Unset]] is unset; a null cell decodes as
    * [[Settable.Null]].
    */
  def settable: ValueCodec[Settable[A]] = new ValueCodec[Settable[A]]:
    def dataType: DataType = ValueCodec.this.dataType

    def encodeValue(s: Settable[A]): Either[String, Value] = s match
      case Settable.Present(a) => ValueCodec.this.encodeValue(a)
      case Settable.Null       => Right(Value.Null)
      case Settable.Unset      => Right(Value.Unset)

    def decodeValue(cell: Option[ByteVector]): Either[String, Settable[A]] = cell match
      case None    => Right(Settable.Null)
      case Some(_) => ValueCodec.this.decodeValue(cell).map(Settable.Present(_))

object ValueCodec:

  /** A non-null value of `dataType` whose bytes are read and written by `codec`, which must consume
    * the whole cell (as every codec in `hognose.protocol.types.CqlCodecs` does). Null cells fail to
    * decode.
    */
  def apply[A](dataType: DataType, codec: scodec.Codec[A]): ValueCodec[A] =
    new Scalar(dataType, codec.complete, None, None)

  /** Like [[apply]], but cells are decoded with `fast`, which reads the well-formed ones directly
    * and hands any other cell to the function it is given, the decoding with `codec`, so that
    * errors stay the same.
    */
  private[cql] def withFastDecode[A](dataType: DataType, codec: scodec.Codec[A])(
      fast: (ByteVector, ByteVector => Either[String, A]) => Either[String, A]
  ): ValueCodec[A] =
    new Scalar(dataType, codec.complete, Some(fast), None)

  /** Like [[withFastDecode]], for the cells of `size` bytes that `read` accepts. */
  private[cql] def ofSize[A](dataType: DataType, codec: scodec.Codec[A], size: Int)(
      read: Read[A]
  ): ValueCodec[A] =
    new Scalar(
      dataType,
      codec.complete,
      Some((bytes, slow) =>
        if bytes.size == size then read.at(bytes.toByteBuffer, 0).toRight("").orElse(slow(bytes))
        else slow(bytes)
      ),
      Some(Fixed(size, read))
    )

  /** Reads the value that starts at `at`; None when only the scodec codec can tell what is wrong
    * with it. Not a `Function2`, which would box `at`.
    */
  private[cql] trait Read[A]:
    def at(buffer: ByteBuffer, at: Int): Option[A]

  /** Values that always take `size` bytes. */
  private[cql] final case class Fixed[A](size: Int, read: Read[A])

  /** A value codec backed by a scodec codec that must consume the whole cell. */
  private final class Scalar[A](
      val dataType: DataType,
      codec: scodec.Codec[A],
      fast: Option[(ByteVector, ByteVector => Either[String, A]) => Either[String, A]],
      override private[cql] val fixed: Option[Fixed[A]]
  ) extends ValueCodec[A]:

    def encodeValue(a: A): Either[String, Value] =
      codec.encode(a).toEither.left.map(_.messageWithContext).flatMap { bits =>
        if bits.size % 8 == 0 then Right(Value.Present(bits.bytes))
        else Left(s"encoded value is ${bits.size} bits, not a whole number of bytes")
      }

    def decodeValue(cell: Option[ByteVector]): Either[String, A] = cell match
      case None =>
        Left(
          s"the column is null, but a ${DataType.cqlName(dataType)} value cannot be null (use opt)"
        )
      case Some(bytes) =>
        fast match
          case Some(read) => read(bytes, slow)
          case None       => slow(bytes)

    private val slow: ByteVector => Either[String, A] =
      bytes => codec.decodeValue(bytes.bits).toEither.left.map(_.messageWithContext)
