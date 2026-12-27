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

/** How a request picks the nodes it tries, in order (its query plan).
  *
  * @param localDatacenter
  *   the data center whose nodes serve requests; `None` takes the data center of the first node the
  *   control connection reaches, which is right when the contact points are in the local DC.
  * @param remoteNodesPerDatacenter
  *   how many nodes of each other data center end the plan, as a last resort; 0 keeps requests in
  *   the local data center. `LOCAL_*` consistency levels then refer to the remote DC.
  * @param tokenAware
  *   whether plans start with the replicas of the statement's routing key, so that the coordinator
  *   holds the data.
  */
final case class LoadBalancing(
    localDatacenter: Option[String] = None,
    remoteNodesPerDatacenter: Int = 0,
    tokenAware: Boolean = true
)

object LoadBalancing:

  /** The query plan of one request:
    *   1. the `replicas` (in their given order, the ring order) that are in `nodes` and in
    *      `localDc`, rotated left by `counter` modulo their number; none when `tokenAware` is off;
    *   1. the other nodes of `localDc` in their order in `nodes`, rotated left by `counter` modulo
    *      their number;
    *   1. for each other data center, in the order of their names, its nodes in their order in
    *      `nodes`, rotated left by `counter` modulo their number, the first
    *      `remoteNodesPerDatacenter` of them.
    *
    * A node appears at most once. Rotating by a per-request `counter` spreads requests over the
    * nodes; it may be negative or overflow (the modulo is never negative).
    *
    * @param nodes
    *   the nodes that are up, in a stable order.
    * @param replicas
    *   the replicas of the routing key, up or not; `Nil` when the statement has none.
    */
  def plan[N](config: LoadBalancing, localDc: String, datacenter: N => String)(
      nodes: Vector[N],
      replicas: List[N],
      counter: Long
  ): List[N] = planner(config, localDc, datacenter)(nodes)(replicas, counter)

  /** [[plan]] for the requests that find the same `nodes` up: they are grouped by data center once.
    */
  private[cluster] def planner[N](config: LoadBalancing, localDc: String, datacenter: N => String)(
      nodes: Vector[N]
  ): (List[N], Long) => List[N] =
    val byDc     = nodes.distinct.groupBy(datacenter)
    val local    = byDc.getOrElse(localDc, Vector.empty)
    val localSet = local.toSet
    val remote   = byDc.toList.filter(_._1 != localDc).sortBy(_._1).map(_._2)
    (replicas, counter) =>
      val preferred =
        if config.tokenAware then replicas.filter(localSet.contains).distinct.toVector
        else Vector.empty
      val others = if preferred.isEmpty then local else local.filterNot(preferred.contains)
      rotate(preferred, counter).toList ++ rotate(others, counter).toList ++
        remote.flatMap(rotate(_, counter).take(config.remoteNodesPerDatacenter))

  /** `items` rotated left by `counter` modulo their number, so that the shift is never negative. */
  private def rotate[A](items: Vector[A], counter: Long): Vector[A] =
    if items.isEmpty then items
    else
      val shift = Math.floorMod(counter, items.size.toLong).toInt
      items.drop(shift) ++ items.take(shift)
