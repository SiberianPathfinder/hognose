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

import cats.Apply
import org.typelevel.twiddles.TwiddleSyntax
import scodec.bits.ByteVector
import hognose.protocol.types.DataType

/** Turns [[length]] consecutive cells of a row into an `A`. */
trait Decoder[A]:

  /** CQL types of the columns this decoder reads, in order. */
  def types: List[DataType]

  /** Decodes exactly [[length]] cells; `None` is a null cell. A different number of cells is an
    * error. `offset` is the position of the first cell in the row and is used only for errors.
    */
  def decode(offset: Int, cells: List[Option[ByteVector]]): Either[Decoder.Error, A]

  /** Number of columns, `types.length`. */
  def length: Int = types.length

  /** Decodes the [[length]] cells of `row` from index `offset`, which the caller has checked `row`
    * has; errors are at their index in `row`. It gives what [[decode]] gives for those cells as a
    * list, and by default that is how it decodes them. The decoders of this library override it to
    * read the row in place, which is how rows are decoded, without a list per decoder.
    */
  def decodeAt(row: IndexedSeq[Option[ByteVector]], offset: Int): Either[Decoder.Error, A] =
    decode(offset, row.slice(offset, offset + length).toList)

  def map[B](f: A => B): Decoder[B] = new Decoder[B]:
    def types: List[DataType] = Decoder.this.types

    override def length: Int = Decoder.this.length

    def decode(offset: Int, cells: List[Option[ByteVector]]): Either[Decoder.Error, B] =
      Decoder.this.decode(offset, cells).map(f)

    override def decodeAt(
        row: IndexedSeq[Option[ByteVector]],
        offset: Int
    ): Either[Decoder.Error, B] =
      Decoder.this.decodeAt(row, offset).map(f)

  /** Like [[map]], but `f` may reject the value; the error covers all of this decoder's cells. */
  def emap[B](f: A => Either[String, B]): Decoder[B] = new Decoder[B]:
    def types: List[DataType] = Decoder.this.types

    override def length: Int = Decoder.this.length

    def decode(offset: Int, cells: List[Option[ByteVector]]): Either[Decoder.Error, B] =
      Decoder.this.decode(offset, cells).flatMap(checked(offset))

    override def decodeAt(
        row: IndexedSeq[Option[ByteVector]],
        offset: Int
    ): Either[Decoder.Error, B] =
      Decoder.this.decodeAt(row, offset).flatMap(checked(offset))

    private def checked(offset: Int)(a: A): Either[Decoder.Error, B] =
      f(a).left.map(message => Decoder.Error(offset, Decoder.this.length, message))

  /** This decoder's cells followed by `that`'s: the first [[length]] cells go to this decoder, the
    * rest to `that` at `offset + length`.
    */
  def product[B](that: Decoder[B]): Decoder[(A, B)] = new Decoder[(A, B)]:
    // computed once: a product of products would otherwise rebuild them for every row
    val types: List[DataType] = Decoder.this.types ++ that.types
    private val split: Int    = Decoder.this.length
    override val length: Int  = split + that.length

    def decode(offset: Int, cells: List[Option[ByteVector]]): Either[Decoder.Error, (A, B)] =
      val (mine, rest) = cells.splitAt(split)
      for
        a <- Decoder.this.decode(offset, mine)
        b <- that.decode(offset + split, rest)
      yield (a, b)

    override def decodeAt(
        row: IndexedSeq[Option[ByteVector]],
        offset: Int
    ): Either[Decoder.Error, (A, B)] =
      for
        a <- Decoder.this.decodeAt(row, offset)
        b <- that.decodeAt(row, offset + split)
      yield (a, b)

  /** `None` when all cells are null, otherwise the decoded value. */
  def opt: Decoder[Option[A]] = new Decoder[Option[A]]:
    def types: List[DataType] = Decoder.this.types

    override def length: Int = Decoder.this.length

    def decode(offset: Int, cells: List[Option[ByteVector]]): Either[Decoder.Error, Option[A]] =
      if cells.size == Decoder.this.length && cells.forall(_.isEmpty) then Right(None)
      else Decoder.this.decode(offset, cells).map(Some(_))

    override def decodeAt(
        row: IndexedSeq[Option[ByteVector]],
        offset: Int
    ): Either[Decoder.Error, Option[A]] =
      @annotation.tailrec
      def allNull(index: Int): Boolean =
        index >= offset + length || (row(index).isEmpty && allNull(index + 1))
      if allNull(offset) then Right(None) else Decoder.this.decodeAt(row, offset).map(Some(_))

object Decoder extends TwiddleSyntax[Decoder]:

  /** Cells `offset until offset + length` of the row could not be decoded. */
  final case class Error(offset: Int, length: Int, message: String)

  given Apply[Decoder] with
    def map[A, B](fa: Decoder[A])(f: A => B): Decoder[B]          = fa.map(f)
    def ap[A, B](ff: Decoder[A => B])(fa: Decoder[A]): Decoder[B] =
      ff.product(fa).map((f, a) => f(a))
    override def product[A, B](fa: Decoder[A], fb: Decoder[B]): Decoder[(A, B)] = fa.product(fb)
