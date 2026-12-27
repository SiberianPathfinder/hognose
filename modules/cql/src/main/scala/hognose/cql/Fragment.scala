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

/** A piece of CQL text with its bind markers and the encoder that fills them, usually made with
  * `cql"..."`. The markers are positional `?`s, one per column of `encoder`, so fragments can be
  * concatenated without renumbering.
  */
final case class Fragment[A](sql: String, encoder: Encoder[A]):

  /** A query whose rows are read with `decoder`. */
  def query[B](decoder: Decoder[B]): Query[A, B] =
    Query(sql, encoder, decoder, StatementOptions.default)

  /** A statement whose result is not read (a write, DDL, `USE`...). */
  def command: Command[A] = Command(sql, encoder, StatementOptions.default)

  /** This fragment with its argument, for statements put together at run time. */
  def apply(argument: A): AppliedFragment = AppliedFragment(this, argument)

  def contramap[B](f: B => A): Fragment[B] = Fragment(sql, encoder.contramap(f))

  /** This fragment's text followed by `that`'s, with no separator; the argument is both arguments.
    */
  def product[B](that: Fragment[B]): Fragment[(A, B)] =
    Fragment(sql + that.sql, encoder.product(that.encoder))

  /** `String.stripMargin` of the text. Bind markers are not affected, as they contain no `|`. */
  def stripMargin: Fragment[A] = Fragment(sql.stripMargin, encoder)

  /** `stripMargin(marginChar)` of the text. */
  def stripMargin(marginChar: Char): Fragment[A] = Fragment(sql.stripMargin(marginChar), encoder)

object Fragment extends TwiddleSyntax[Fragment]:

  /** Text without bind markers. Unlike `cql"..."`, the text need not be a literal, so never build
    * it from untrusted input.
    */
  def const(sql: String): Fragment[Void] = Fragment(sql, Void.codec)

  /** `n` bind markers separated by `", "`: the text the interpolator writes for an encoder of `n`
    * columns, e.g. `?, ?, ?` for `int *: text *: boolean`.
    */
  def markers(n: Int): String = List.fill(n)("?").mkString(", ")

  given ContravariantSemigroupal[Fragment] with
    def contramap[A, B](fa: Fragment[A])(f: B => A): Fragment[B]          = fa.contramap(f)
    def product[A, B](fa: Fragment[A], fb: Fragment[B]): Fragment[(A, B)] = fa.product(fb)
