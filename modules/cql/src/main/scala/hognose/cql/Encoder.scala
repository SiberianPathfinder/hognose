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

import cats.ContravariantSemigroupal
import org.typelevel.twiddles.TwiddleSyntax
import hognose.protocol.Value
import hognose.protocol.types.DataType

/** Turns an `A` into the values of [[length]] consecutive bind markers. */
trait Encoder[A]:

  /** CQL types of the bind markers this encoder fills, in order. */
  def types: List[DataType]

  /** One value per entry of [[types]], or the first value that cannot be encoded. */
  def encode(a: A): Either[Encoder.Error, List[Value]]

  /** Number of bind markers, `types.length`. */
  def length: Int = types.length

  def contramap[B](f: B => A): Encoder[B] = new Encoder[B]:
    def types: List[DataType] = Encoder.this.types

    def encode(b: B): Either[Encoder.Error, List[Value]] = Encoder.this.encode(f(b))

  /** This encoder's markers followed by `that`'s. Errors from `that` are shifted by [[length]]. */
  def product[B](that: Encoder[B]): Encoder[(A, B)] = new Encoder[(A, B)]:
    def types: List[DataType] = Encoder.this.types ++ that.types

    def encode(pair: (A, B)): Either[Encoder.Error, List[Value]] =
      for
        left  <- Encoder.this.encode(pair._1)
        right <- that
          .encode(pair._2)
          .left
          .map(error => Encoder.Error(error.offset + Encoder.this.length, error.message))
      yield left ++ right

  /** `None` encodes as [[length]] nulls. */
  def opt: Encoder[Option[A]] = new Encoder[Option[A]]:
    def types: List[DataType] = Encoder.this.types

    def encode(option: Option[A]): Either[Encoder.Error, List[Value]] = option match
      case Some(a) => Encoder.this.encode(a)
      case None    => Right(List.fill(Encoder.this.length)(Value.Null))

object Encoder extends TwiddleSyntax[Encoder]:

  /** The value for the bind marker at `offset` (counted from this encoder's first marker) could not
    * be encoded.
    */
  final case class Error(offset: Int, message: String)

  /** No bind markers. With [[cons]], builds the tuple encoders of `cql"..."`. */
  val emptyTuple: Encoder[EmptyTuple] = new Encoder[EmptyTuple]:
    def types: List[DataType] = Nil

    def encode(empty: EmptyTuple): Either[Encoder.Error, List[Value]] = Right(Nil)

  /** `head`'s markers followed by `tail`'s, as `product`, for a tuple argument. Unlike `*:`, a
    * tuple `head` stays one element of the tuple.
    */
  def cons[H, T <: Tuple](head: Encoder[H], tail: Encoder[T]): Encoder[H *: T] =
    head.product(tail).contramap[H *: T](tuple => (tuple.head, tuple.tail))

  given ContravariantSemigroupal[Encoder] with
    def contramap[A, B](fa: Encoder[A])(f: B => A): Encoder[B]         = fa.contramap(f)
    def product[A, B](fa: Encoder[A], fb: Encoder[B]): Encoder[(A, B)] = fa.product(fb)
