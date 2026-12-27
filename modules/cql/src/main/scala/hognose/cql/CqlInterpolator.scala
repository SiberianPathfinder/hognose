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

import scala.annotation.nowarn
import scala.quoted.*

extension (inline sc: StringContext)
  /** A [[Fragment]] from CQL text with interpolated arguments:
    *   - an [[Encoder]] (any codec) becomes its bind markers, `?` per column separated by `", "`,
    *     and adds its type to the fragment's argument;
    *   - a [[Fragment]] is spliced in with its markers and adds its argument type;
    *   - a `String` written as `#$name` is spliced in as text, without a marker. It is not escaped,
    *     so never splice untrusted input.
    *
    * The argument is [[Void]] without typed arguments, the type itself for one, and a tuple of all
    * of them in order for several: `cql"... $int ... $text"` is a `Fragment[(Int, String)]`.
    * Arguments of type `Void` (fragments without markers) are left out of it. Anything else is a
    * compile error. Escapes in the text, such as `\n`, are processed as by `s"..."`.
    */
  transparent inline def cql(inline args: Any*): Any = ${ CqlInterpolator.cqlImpl('sc, 'args) }

private[cql] object CqlInterpolator:

  /** One piece of the fragment: its text and, when it has markers, its encoder. */
  private final case class Piece(sql: Expr[String], encoder: Option[Expr[Encoder[?]]])

  // Scala 3.3 reports the type variables bound in quote patterns (`Encoder[t]`) as unused even
  // when they are used.
  @nowarn("msg=unused local definition")
  def cqlImpl(sc: Expr[StringContext], args: Expr[Seq[Any]])(using Quotes): Expr[Any] =
    import quotes.reflect.*

    val parts: List[String] = sc match
      case '{ StringContext(${ Varargs(Exprs(literals)) }*) } =>
        // Escapes like \n are processed as by s"...", at compile time.
        try literals.toList.map(StringContext.processEscapes)
        catch
          case e: StringContext.InvalidEscapeException =>
            report.errorAndAbort(s"cql\"...\": ${e.getMessage}")
      case _ => report.errorAndAbort("cql\"...\" needs literal text")

    val arguments: List[Expr[Any]] = args match
      case Varargs(exprs) => exprs.toList
      case _              => report.errorAndAbort("cql\"...\" needs its arguments written out")

    def isVoid[T: Type]: Boolean = TypeRepr.of[T] =:= TypeRepr.of[Void]

    /** The piece for one argument; `afterHash` when the text before it ends with `#`. */
    def piece(argument: Expr[Any], afterHash: Boolean): Piece =
      argument match
        case '{ $s: String } if afterHash => Piece(s, None)
        case '{ $f: Fragment[t] }         =>
          Piece('{ $f.sql }, Option.when(!isVoid[t])('{ $f.encoder }))
        case '{ $e: Encoder[t] } =>
          Piece('{ Fragment.markers($e.length) }, Option.when(!isVoid[t])(e))
        case other =>
          report.errorAndAbort(
            s"cql\"...\" cannot interpolate a ${other.asTerm.tpe.widen.show}: expected an Encoder, " +
              "a Fragment, or a String spliced as #$name",
            other
          )

    /** A `#` right before a spliced string is syntax, not text. */
    def splicesText(before: String, argument: Expr[Any]): Boolean =
      before.endsWith("#") && (argument match
        case '{ ${ _ }: String } => true
        case _                   => false)

    val pieces: List[Piece] =
      parts.zip(arguments).flatMap { (before, argument) =>
        val spliced = splicesText(before, argument)
        val text    = if spliced then before.dropRight(1) else before
        List(Piece(Expr(text), None), piece(argument, spliced))
      } :+ Piece(Expr(parts.last), None)

    val sql: Expr[String] = pieces
      .map(_.sql)
      .filter {
        case Expr("") => false
        case _        => true
      }
      .reduceLeftOption((a, b) => '{ $a + $b })
      .getOrElse(Expr(""))

    /** The encoders as one encoder of the tuple of their types; typed `Any` so that matching on the
      * result binds the exact encoder type.
      */
    def tupled(encoders: List[Expr[Encoder[?]]]): Expr[Any] =
      encoders.foldRight[Expr[Any]]('{ Encoder.emptyTuple }) { (head, tail) =>
        (head, tail) match
          case ('{ $h: Encoder[ht] }, '{ type tt <: Tuple; $t: Encoder[`tt`] }) =>
            '{ Encoder.cons[ht, tt]($h, $t) }
          case _ => report.errorAndAbort("cql\"...\": cannot combine the argument encoders")
      }

    pieces.flatMap(_.encoder) match
      case Nil                       => '{ Fragment[Void]($sql, Void.codec) }
      case List('{ $e: Encoder[t] }) => '{ Fragment[t]($sql, $e) }
      case several                   =>
        tupled(several) match
          case '{ $e: Encoder[t] } => '{ Fragment[t]($sql, $e) }
          case _ => report.errorAndAbort("cql\"...\": cannot combine the argument encoders")
