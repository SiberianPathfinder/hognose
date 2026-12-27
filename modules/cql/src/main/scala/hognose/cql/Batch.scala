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

import hognose.protocol.message.BatchType

/** A command together with its argument, made with `command(args)`: one statement of a [[Batch]].
  */
sealed trait BoundCommand:
  type A
  def command: Command[A]
  def args: A

object BoundCommand:
  def apply[A0](command0: Command[A0], args0: A0): BoundCommand =
    new BoundCommand:
      type A = A0
      def command: Command[A0] = command0
      def args: A0             = args0

/** Commands run as one BATCH request. Commands with markers are prepared (and typechecked) first;
  * commands without markers are sent as text. Only the batch's own options apply: the consistency,
  * serial consistency, tracing and timeout; page sizes and the commands' own options are ignored.
  */
final case class Batch(
    batchType: BatchType,
    commands: List[BoundCommand],
    options: StatementOptions = StatementOptions.default
):
  /** This batch with `command` appended. */
  def :+(command: BoundCommand): Batch = copy(commands = commands :+ command)

  /** This batch with the commands of `that` appended; the options stay this batch's. */
  def ++(that: Batch): Batch = copy(commands = commands ++ that.commands)

  def withOptions(f: StatementOptions => StatementOptions): Batch = copy(options = f(options))

  /** A short description for errors and traces: `"BATCH of <n> statements: <sql 1>; <sql 2>"`, with
    * `"; ..."` in place of the statements after the first [[Batch.MaxDescribed]].
    */
  def describe: String =
    val shown = commands.take(Batch.MaxDescribed).map(_.command.sql).mkString("; ")
    val more  = if commands.sizeIs > Batch.MaxDescribed then "; ..." else ""
    s"BATCH of ${commands.size} statements: $shown$more"

object Batch:
  /** How many statements [[Batch.describe]] shows: it is built for every batch sent. */
  private[cql] val MaxDescribed: Int = 10

  /** Atomic: all commands are applied or none is (through the batch log). */
  def logged(commands: BoundCommand*): Batch = Batch(BatchType.Logged, commands.toList)

  /** Not atomic; meant for writes to one partition. */
  def unlogged(commands: BoundCommand*): Batch = Batch(BatchType.Unlogged, commands.toList)

  /** Counter updates only. */
  def counter(commands: BoundCommand*): Batch = Batch(BatchType.Counter, commands.toList)

/** The outcome of a conditional write (`IF NOT EXISTS`, `IF EXISTS`, `IF <condition>`), from the
  * `[applied]` column of its result.
  */
enum Conditional[+B]:
  case Applied

  /** The condition failed. `current` holds the columns Cassandra returned after `[applied]` (the
    * existing row for `IF NOT EXISTS`, the conditioned columns otherwise), or `None` when it
    * returned no other columns, e.g. because the row does not exist.
    */
  case NotApplied(current: Option[B])
