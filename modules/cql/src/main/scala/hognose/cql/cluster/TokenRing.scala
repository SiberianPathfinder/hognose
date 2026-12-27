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

import scala.annotation.tailrec
import scala.collection.Searching

/** The ring of tokens of the nodes `N`, and where each keyspace's replicas are.
  *
  * `N` is any value that identifies a node by equality; `datacenter` and `rack` place it.
  */
private[cql] final class TokenRing[N] private (
    ring: Vector[(Token, N)],
    datacenter: N => String,
    rack: N => String
):

  /** Whether no node has tokens, so that no replicas can be computed. */
  def isEmpty: Boolean = ring.isEmpty

  /** The token values of the ring, ascending, for binary search. */
  private lazy val tokenValues: Vector[Long] = ring.map(_._1.value)

  /** The nodes on the ring and, per data center, how many there are and how many racks they span.
    */
  private final case class DcCensus(nodes: Int, racks: Int)

  private lazy val census: Map[String, DcCensus] =
    ring.map(_._2).distinct.groupBy(datacenter).map { (dc, dcNodes) =>
      dc -> DcCensus(dcNodes.size, dcNodes.map(rack).distinct.size)
    }

  /** The nodes holding `token` under `replication`, primary replica first, in the order Cassandra
    * (4.0 and later) picks them. The walk starts at the first ring entry whose token is `>= token`
    * (the owner of the range containing it), wrapping to the start of the ring, and visits each
    * entry once.
    *   - [[Replication.Simple]]: the first `factor` distinct nodes of the walk.
    *   - [[Replication.NetworkTopology]]: data centers with a factor of 0 or without nodes on the
    *     ring are skipped. For every other data center, `wanted = min(factor, nodes of the DC)` and
    *     `repeats = factor - racks of the DC` (racks are counted over the DC's nodes on the ring).
    *     A node of the DC that is not chosen yet is taken when its rack has not been seen in the
    *     DC, or else while `repeats > 0`, which it decrements; the DC is done after `wanted` nodes.
    *     The walk stops when every DC is done, and the result lists nodes in the order they were
    *     taken, across data centers.
    *   - [[Replication.Other]], or an empty ring: no nodes.
    */
  def replicas(replication: Replication, token: Token): List[N] =
    if ring.isEmpty then Nil
    else
      replication match
        case Replication.Simple(factor) =>
          walkFrom(token).map(_._2).distinct.take(factor).toList
        case Replication.NetworkTopology(factors) => networkTopology(factors, walkFrom(token))
        case Replication.Other(_)                 => Nil

  /** The ring entries from the owner of `token` on, wrapping around to the start of the ring. */
  private def walkFrom(token: Token): Iterator[(Token, N)] =
    val start = tokenValues.search(token.value) match
      case Searching.Found(index)          => index
      case Searching.InsertionPoint(index) => index
    val from = if start == ring.size then 0 else start
    (Iterator.range(from, ring.size) ++ Iterator.range(0, from)).map(ring(_))

  /** The replicas of one data center's quota, while tracking which racks and nodes were taken. */
  private final case class Quota(wanted: Int, repeats: Int, taken: Int)

  private final case class Picking(
      quotas: Map[String, Quota],
      racks: Set[(String, String)],
      chosen: Set[N],
      picked: List[N]
  )

  private def networkTopology(factors: Map[String, Int], walk: Iterator[(Token, N)]): List[N] =
    val quotas: Map[String, Quota] = factors.flatMap { (dc, factor) =>
      census.get(dc).flatMap { dcCensus =>
        Option.when(factor > 0) {
          dc -> Quota(
            wanted = math.min(factor, dcCensus.nodes),
            repeats = factor - dcCensus.racks,
            taken = 0
          )
        }
      }
    }
    pickUntilDone(walk, Picking(quotas, Set.empty, Set.empty, Nil)).picked.reverse

  /** Picks along the walk until every data center has its `wanted` nodes, or the walk ends. */
  @tailrec
  private def pickUntilDone(walk: Iterator[(Token, N)], picking: Picking): Picking =
    if walk.hasNext && picking.quotas.exists((_, quota) => quota.taken < quota.wanted) then
      pickUntilDone(walk, pick(picking, walk.next()._2))
    else picking

  /** Takes `node` if its data center still needs replicas, it is not taken yet, and either its rack
    * is new in the data center or a repeat is left.
    */
  private def pick(picking: Picking, node: N): Picking =
    val dc      = datacenter(node)
    val rackKey = (dc, rack(node))
    picking.quotas.get(dc) match
      case Some(quota) if quota.taken < quota.wanted && !picking.chosen.contains(node) =>
        val isNewRack = !picking.racks.contains(rackKey)
        if isNewRack || quota.repeats > 0 then
          val updated = quota.copy(
            taken = quota.taken + 1,
            repeats = if isNewRack then quota.repeats else quota.repeats - 1
          )
          Picking(
            picking.quotas.updated(dc, updated),
            picking.racks + rackKey,
            picking.chosen + node,
            node :: picking.picked
          )
        else picking
      case _ => picking

private[cql] object TokenRing:

  /** The ring of `nodes` and their tokens, sorted by token. When several nodes claim the same
    * token, the one listed last wins, as when Cassandra's token metadata is updated in turn.
    */
  def apply[N](nodes: List[(N, Set[Token])])(
      datacenter: N => String,
      rack: N => String
  ): TokenRing[N] =
    val claims = nodes.flatMap((node, tokens) => tokens.toList.map(_ -> node))
    val owners = claims.foldLeft(Map.empty[Token, N]) { case (acc, (token, node)) =>
      acc.updated(token, node)
    }
    new TokenRing[N](owners.toVector.sortBy(_._1), datacenter, rack)
