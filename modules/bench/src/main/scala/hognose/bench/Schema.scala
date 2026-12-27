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

package hognose.bench

import cats.effect.IO
import cats.effect.syntax.all.*
import cats.syntax.all.*
import hognose.cql.*
import hognose.cql.codec.all.*

import java.time.Instant
import java.util.UUID

/** The keyspace of the benchmarks and its data, which is deterministic so that every driver can
  * check what it reads:
  *
  * {{{
  * CREATE TABLE bench.kv (id int PRIMARY KEY, v text)
  * CREATE TABLE bench.wide (p int, c int, name text, amount bigint, score double, id uuid,
  *                          at timestamp, PRIMARY KEY (p, c))
  * }}}
  *
  * `kv` holds the rows `0 until KvRows` with [[valueOf]], and `wide` the partition 0 with the rows
  * [[wideRow]] `0 until WideRows`. The benchmarks overwrite `kv` rows with the same values, so the
  * data stays as seeded.
  */
object Schema:

  // constants, which the JMH annotations of DriverBench can name
  final val Keyspace    = "bench"
  final val KvRows      = 10000
  final val WideRows    = 20000
  final val ValueLength = 100

  /** The seeded value of the `kv` row `id`, [[ValueLength]] characters. */
  def valueOf(id: Int): String =
    val unit = s"value-$id;"
    (unit * (ValueLength / unit.length + 1)).take(ValueLength)

  /** A row of `wide`, without its partition key. */
  final case class WideRow(
      c: Int,
      name: String,
      amount: Long,
      score: Double,
      id: UUID,
      at: Instant
  ):
    def checksum: Long = Schema.checksum(c, name, amount, score, id, at)

  /** The seeded row `c` of the partition `p` of `wide`. */
  def wideRow(p: Int, c: Int): WideRow =
    WideRow(
      c,
      s"row-$p-$c",
      c.toLong * 1000003L,
      c / 7.0,
      new UUID(p.toLong, c.toLong * 7919L),
      Instant.ofEpochMilli(1700000000000L + c.toLong * 1000L)
    )

  /** What each driver computes from the columns of a `wide` row it read. */
  def checksum(c: Int, name: String, amount: Long, score: Double, id: UUID, at: Instant): Long =
    c.toLong * 31L + name.hashCode.toLong + amount + java.lang.Double.doubleToLongBits(score) +
      (id.getMostSignificantBits ^ id.getLeastSignificantBits) + at.toEpochMilli

  /** The result of [[Workload.scan]] of the partition 0. */
  val expectedScan: Long = (0 until WideRows).map(wideRow(0, _).checksum).sum

  /** Creates the keyspace and tables when missing and writes the seeded rows, `session` being
    * outside any keyspace. Writing the same rows again changes nothing, so it can run before every
    * benchmark run.
    */
  def create(session: Session[IO]): IO[Unit] =
    val ddl = List(
      s"CREATE KEYSPACE IF NOT EXISTS $Keyspace WITH replication = " +
        "{'class': 'SimpleStrategy', 'replication_factor': 1}",
      s"CREATE TABLE IF NOT EXISTS $Keyspace.kv (id int PRIMARY KEY, v text)",
      s"CREATE TABLE IF NOT EXISTS $Keyspace.wide (p int, c int, name text, amount bigint, " +
        "score double, id uuid, at timestamp, PRIMARY KEY (p, c))"
    )
    val insertKv   = cql"INSERT INTO #$Keyspace.kv (id, v) VALUES ($int, $text)".command
    val insertWide =
      cql"""INSERT INTO #$Keyspace.wide (p, c, name, amount, score, id, at)
            VALUES ($int, $int, $text, $bigint, $double, $uuid, $timestamp)""".command
    for
      _    <- ddl.traverse_(statement => session.execute(Fragment.const(statement).command)(Void))
      kv   <- session.prepare(insertKv)
      wide <- session.prepare(insertWide)
      _    <- (0 until KvRows).toList.parTraverseN(64)(id => kv.execute((id, valueOf(id))))
      _    <- (0 until WideRows).toList.parTraverseN(64) { c =>
        val row = wideRow(0, c)
        wide.execute((0, row.c, row.name, row.amount, row.score, row.id, row.at))
      }
    yield ()
