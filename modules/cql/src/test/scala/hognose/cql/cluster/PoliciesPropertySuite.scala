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

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

/** Invariants of query plans over random layouts of nodes, whatever the config. The exact plans are
  * in [[PoliciesGoldenSuite]].
  */
class PoliciesPropertySuite extends ScalaCheckSuite:

  /** Nodes are the ids `0 until 10`; the data center of an id is `dc<id % 3>`. */
  private val universe: Vector[Int] = Vector.range(0, 10)

  private def dc(id: Int): String = s"dc${id % 3}"

  /** One request: the nodes that are up (a random subset, in random order), the replicas of its key
    * (possibly down, repeated or unknown), the local data center, the config and the counter.
    */
  private final case class Query(
      up: Vector[Int],
      replicas: List[Int],
      localDc: String,
      config: LoadBalancing,
      counter: Long
  )

  private val query: Gen[Query] =
    for
      up         <- Gen.someOf(universe).map(_.toVector)
      replicas   <- Gen.listOf(Gen.choose(0, 12))
      localDc    <- Gen.oneOf("dc0", "dc1", "dc2", "dc9")
      remote     <- Gen.choose(0, 12)
      tokenAware <- Gen.oneOf(true, false)
      counter    <- Gen.choose(-1000L, 1000L)
    yield Query(up, replicas, localDc, LoadBalancing(None, remote, tokenAware), counter)

  private def planOf(q: Query): List[Int] =
    LoadBalancing.plan[Int](q.config, q.localDc, dc)(q.up, q.replicas, q.counter)

  /** The replicas of the query that are up and in the local data center, without repeats. */
  private def localReplicas(q: Query): List[Int] =
    val upSet = q.up.toSet
    q.replicas.filter(id => upSet.contains(id) && dc(id) == q.localDc).distinct

  /** A counter step after which every rotation of the local order comes back to the same place: a
    * multiple of both rotation sizes, the local replicas and the other local nodes.
    */
  private def period(q: Query): Long =
    val preferred = if q.config.tokenAware then localReplicas(q).size else 0
    val others    = q.up.count(id => dc(id) == q.localDc) - preferred
    math.max(preferred, 1).toLong * math.max(others, 1)

  property("a plan has no duplicates"):
    forAll(query)(q => planOf(q).distinct.size == planOf(q).size)

  property("a plan only holds nodes that are up"):
    forAll(query) { q =>
      val upSet = q.up.toSet
      planOf(q).forall(upSet.contains)
    }

  property("without remote nodes a plan stays in the local data center"):
    forAll(query) { q =>
      val local = q.copy(config = q.config.copy(remoteNodesPerDatacenter = 0))
      planOf(local).forall(id => dc(id) == q.localDc)
    }

  property("with every remote node allowed, the plan is a permutation of the nodes that are up"):
    forAll(query) { q =>
      val all = q.copy(config = q.config.copy(remoteNodesPerDatacenter = universe.size))
      planOf(all).sorted == q.up.sorted
    }

  property("with token awareness, the local replicas that are up come first"):
    forAll(query) { q =>
      val aware    = q.copy(config = q.config.copy(tokenAware = true))
      val replicas = localReplicas(aware)
      planOf(aware).take(replicas.size).toSet == replicas.toSet
    }

  property("the local order is the same when the counter moves by a whole period"):
    forAll(query, Gen.choose(-5L, 5L)) { (q, k) =>
      val moved = q.copy(counter = q.counter + period(q) * k)
      planOf(q).filter(id => dc(id) == q.localDc) == planOf(moved).filter(id => dc(id) == q.localDc)
    }
