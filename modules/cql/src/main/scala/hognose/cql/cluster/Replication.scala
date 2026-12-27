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

package hognose.cql.cluster

/** How a keyspace places replicas: the `replication` column of `system_schema.keyspaces`. */
enum Replication:
  /** `SimpleStrategy`: `factor` nodes in ring order, ignoring data centers. */
  case Simple(factor: Int)

  /** `NetworkTopologyStrategy`: `factors(dc)` nodes in each data center, spread across racks. */
  case NetworkTopology(factors: Map[String, Int])

  /** Any other strategy (`LocalStrategy`, `EverywhereStrategy`, a custom class), or options that do
    * not parse; replicas are not computed for it.
    */
  case Other(className: String)

object Replication:

  /** Reads the replication options of a keyspace. `class` is either a full class name
    * (`org.apache.cassandra.locator.SimpleStrategy`) or a short one (`SimpleStrategy`); only the
    * part after the last dot counts.
    *   - `SimpleStrategy` takes `replication_factor`.
    *   - `NetworkTopologyStrategy` takes every key other than `class` and `replication_factor` as a
    *     data center name.
    *
    * A factor is a decimal number of replicas, or for transient replication `"<all>/<transient>"`,
    * of which `<all>` counts (transient replicas are replicas too). A missing, negative or
    * malformed factor, or a missing `class`, makes the whole value `Other` with the class name as
    * given (empty when missing).
    */
  def parse(options: Map[String, String]): Replication =
    val className = options.getOrElse("class", "")
    val strategy  = className.substring(className.lastIndexOf('.') + 1)
    val other     = Other(className)
    strategy match
      case "SimpleStrategy" =>
        options.get("replication_factor").flatMap(factor).fold[Replication](other)(Simple(_))
      case "NetworkTopologyStrategy" =>
        val dcs     = options.removed("class").removed("replication_factor").toList
        val factors = dcs.flatMap((dc, text) => factor(text).map(dc -> _))
        if factors.size == dcs.size then NetworkTopology(factors.toMap) else other
      case _ => other

  /** A replica count: a non-negative decimal, or `"<all>/<transient>"` where `<all>` counts. */
  private def factor(text: String): Option[Int] =
    text.split("/", -1).toList match
      case List(all)                 => count(all)
      case List(all, transientCount) => count(all).flatMap(n => count(transientCount).map(_ => n))
      case _                         => None

  private def count(text: String): Option[Int] = text.toIntOption.filter(_ >= 0)
