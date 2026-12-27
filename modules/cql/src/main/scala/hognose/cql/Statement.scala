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

import cats.Monoid
import hognose.protocol.Consistency

import scala.concurrent.duration.FiniteDuration

/** Per-statement settings. `None` takes the session's default (see [[orElse]]).
  *
  * @param pageSize
  *   rows per page when the result is streamed or paged.
  * @param idempotent
  *   whether running the statement twice has the same effect as once; only idempotent statements
  *   are retried after a write timeout or run speculatively.
  * @param timeout
  *   how long to wait for the response; the request is abandoned after that.
  * @param tracing
  *   ask Cassandra to trace the request.
  */
final case class StatementOptions(
    consistency: Option[Consistency] = None,
    serialConsistency: Option[Consistency] = None,
    pageSize: Option[Int] = None,
    idempotent: Option[Boolean] = None,
    timeout: Option[FiniteDuration] = None,
    tracing: Option[Boolean] = None
):
  /** Every option that is `None` here taken from `defaults`. */
  def orElse(defaults: StatementOptions): StatementOptions =
    StatementOptions(
      consistency = consistency.orElse(defaults.consistency),
      serialConsistency = serialConsistency.orElse(defaults.serialConsistency),
      pageSize = pageSize.orElse(defaults.pageSize),
      idempotent = idempotent.orElse(defaults.idempotent),
      timeout = timeout.orElse(defaults.timeout),
      tracing = tracing.orElse(defaults.tracing)
    )

object StatementOptions:
  val default: StatementOptions = StatementOptions()

/** A statement that returns rows: CQL text with `?` markers filled by `encoder`, rows read by
  * `decoder`.
  */
final case class Query[A, B](
    sql: String,
    encoder: Encoder[A],
    decoder: Decoder[B],
    options: StatementOptions = StatementOptions.default
):
  def contramap[C](f: C => A): Query[C, B] = Query(sql, encoder.contramap(f), decoder, options)

  def map[C](f: B => C): Query[A, C] = Query(sql, encoder, decoder.map(f), options)

  def withOptions(f: StatementOptions => StatementOptions): Query[A, B] =
    Query(sql, encoder, decoder, f(options))

/** A statement whose result is not read: CQL text with `?` markers filled by `encoder`. */
final case class Command[A](
    sql: String,
    encoder: Encoder[A],
    options: StatementOptions = StatementOptions.default
):
  def contramap[C](f: C => A): Command[C] = Command(sql, encoder.contramap(f), options)

  def withOptions(f: StatementOptions => StatementOptions): Command[A] =
    Command(sql, encoder, f(options))

  /** This command with its argument, for a [[Batch]]. */
  def apply(args: A): BoundCommand = BoundCommand(this, args)

/** A fragment together with its argument, for statements put together at run time: combine them
  * with `|+|` (or `combineAll`, `intercalate`...), then run `fragment` with `argument`.
  */
sealed trait AppliedFragment:
  type A
  def fragment: Fragment[A]
  def argument: A

  /** The text of [[fragment]]. */
  final def sql: String = fragment.sql

  /** This fragment's text followed by `that`'s; the argument is both arguments. */
  def |+|(that: AppliedFragment): AppliedFragment =
    AppliedFragment.combine(fragment, argument, that.fragment, that.argument)

object AppliedFragment:
  def apply[A0](fragment0: Fragment[A0], argument0: A0): AppliedFragment =
    new AppliedFragment:
      type A = A0
      def fragment: Fragment[A] = fragment0
      def argument: A           = argument0

  /** The two texts and the two arguments as one applied fragment; the type of each argument is
    * bound here, so the two sides need not share one.
    */
  private def combine[X, Y](x: Fragment[X], a: X, y: Fragment[Y], b: Y): AppliedFragment =
    AppliedFragment(x.product(y), (a, b))

  /** No text and no markers, the identity of `|+|`. */
  val empty: AppliedFragment = AppliedFragment(Fragment.const(""), Void)

  /** Text without markers, see [[Fragment.const]]. */
  def const(sql: String): AppliedFragment = AppliedFragment(Fragment.const(sql), Void)

  given Monoid[AppliedFragment] with
    def empty: AppliedFragment                                           = AppliedFragment.empty
    def combine(x: AppliedFragment, y: AppliedFragment): AppliedFragment = x |+| y
