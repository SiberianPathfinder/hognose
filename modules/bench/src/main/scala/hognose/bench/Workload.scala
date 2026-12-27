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

import cats.effect.{IO, Resource}
import com.comcast.ip4s.{Host, SocketAddress}
import hognose.protocol.ProtocolVersion

/** How both drivers connect for a run.
  *
  * @param protocol
  *   the protocol version, pinned: V4 or V5.
  * @param lz4
  *   whether the connection compresses with lz4.
  */
final case class Settings(protocol: ProtocolVersion, lz4: Boolean):
  override def toString: String = s"${protocol.toString.toLowerCase}${if lz4 then " lz4" else ""}"

object Settings:
  /** Every combination the integration tests check. */
  val all: List[Settings] =
    for
      protocol <- List(ProtocolVersion.V4, ProtocolVersion.V5)
      lz4      <- List(false, true)
    yield Settings(protocol, lz4)

/** The work the benchmarks measure, done the same way by each driver over the tables of [[Schema]]:
  * statements prepared once up front, the drivers' default consistency (LOCAL_ONE) and page size
  * (5000), one connection to one node. Every method blocks until its requests are done and fails
  * with an exception when one of them fails.
  */
trait Workload:

  /** The value of the row `id` of `kv`; fails when there is no such row. */
  def readOne(id: Int): String

  /** Writes `value` into the row `id` of `kv`. */
  def writeOne(id: Int, value: String): Unit

  /** Reads the rows `ids` of `kv` with all their requests in flight at once, and returns the total
    * length of their values; a missing row counts as 0.
    */
  def readMany(ids: Array[Int]): Long

  /** Writes `value(id)` into each row `ids` of `kv`, with all the requests in flight at once. */
  def writeMany(ids: Array[Int], value: Int => String): Unit

  /** Reads every row of the partition `p` of `wide` page by page, decoding every column, and
    * returns the sum of their [[Schema.checksum]]s.
    */
  def scan(p: Int): Long

object Workload:

  /** The names the benchmarks know the drivers by; `datastax-io` is DataStax called from `IO`. */
  val Drivers: List[String] = List("hognose", "datastax", "datastax-io")

  /** A session of the driver named `driver` (one of [[Drivers]]) to the single node at `contact`,
    * in the keyspace of [[Schema]].
    */
  def open(
      driver: String,
      contact: SocketAddress[Host],
      settings: Settings
  ): Resource[IO, Workload] =
    driver match
      case "hognose"     => HognoseWorkload(contact, settings)
      case "datastax"    => DataStaxWorkload(contact, settings)
      case "datastax-io" => DataStaxWorkload(contact, settings, io = true)
      case other         =>
        Resource.raiseError[IO, Workload, Throwable](
          new IllegalArgumentException(s"unknown driver $other, expected one of $Drivers")
        )
