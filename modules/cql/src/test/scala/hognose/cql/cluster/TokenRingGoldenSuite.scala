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

/** Replica placement worked out by hand from the walk Cassandra 4.0+ does, and the parsing of
  * `system_schema.keyspaces.replication`.
  */
class TokenRingGoldenSuite extends munit.FunSuite:

  /** A node of the test rings: name, data center, rack. */
  private final case class N(name: String, dc: String, rack: String)

  private def ring(nodes: (N, Set[Long])*): TokenRing[N] =
    TokenRing(nodes.toList.map((n, tokens) => n -> tokens.map(Token(_))))(_.dc, _.rack)

  private def names(nodes: List[N]): List[String] = nodes.map(_.name)

  private val n1 = N("n1", "dc1", "r1")
  private val n2 = N("n2", "dc1", "r1")
  private val n3 = N("n3", "dc1", "r1")
  private val n4 = N("n4", "dc1", "r1")

  /** 0 → n1, 100 → n2, 200 → n3, 300 → n4. */
  private val simple = ring(n1 -> Set(0L), n2 -> Set(100L), n3 -> Set(200L), n4 -> Set(300L))

  test("SimpleStrategy starts at the first token >= the key's token"):
    assertEquals(names(simple.replicas(Replication.Simple(3), Token(50))), List("n2", "n3", "n4"))
    assertEquals(names(simple.replicas(Replication.Simple(3), Token(100))), List("n2", "n3", "n4"))
    assertEquals(names(simple.replicas(Replication.Simple(1), Token(0))), List("n1"))

  test("SimpleStrategy wraps around the ring"):
    assertEquals(names(simple.replicas(Replication.Simple(3), Token(300))), List("n4", "n1", "n2"))
    assertEquals(names(simple.replicas(Replication.Simple(3), Token(301))), List("n1", "n2", "n3"))
    assertEquals(
      names(simple.replicas(Replication.Simple(2), Token(Long.MaxValue))),
      List("n1", "n2")
    )
    assertEquals(
      names(simple.replicas(Replication.Simple(2), Token(Long.MinValue))),
      List("n1", "n2")
    )

  test("SimpleStrategy with a factor above the node count takes every node once"):
    assertEquals(
      names(simple.replicas(Replication.Simple(10), Token(150))),
      List("n3", "n4", "n1", "n2")
    )
    assertEquals(simple.replicas(Replication.Simple(0), Token(150)), Nil)

  test("SimpleStrategy skips nodes already taken (vnodes)"):
    // 0 → n1, 100 → n2, 150 → n1, 200 → n3, 250 → n2
    val vnodes = ring(n1 -> Set(0L, 150L), n2 -> Set(100L, 250L), n3 -> Set(200L))
    assertEquals(names(vnodes.replicas(Replication.Simple(2), Token(120))), List("n1", "n3"))
    assertEquals(names(vnodes.replicas(Replication.Simple(3), Token(120))), List("n1", "n3", "n2"))
    assertEquals(names(vnodes.replicas(Replication.Simple(2), Token(160))), List("n3", "n2"))
    assertEquals(names(vnodes.replicas(Replication.Simple(3), Token(260))), List("n1", "n2", "n3"))

  private val a1 = N("a1", "dc1", "r1")
  private val a2 = N("a2", "dc1", "r1")
  private val a3 = N("a3", "dc1", "r2")
  private val a4 = N("a4", "dc1", "r2")
  private val b1 = N("b1", "dc2", "r1")
  private val b2 = N("b2", "dc2", "r1")
  private val b3 = N("b3", "dc2", "r1")

  /** 0 → a1, 100 → b1, 200 → a2, 300 → b2, 400 → a3, 500 → b3, 600 → a4. dc1 has racks r1 (a1, a2)
    * and r2 (a3, a4); dc2 has only r1.
    */
  private val twoDcs = ring(
    a1 -> Set(0L),
    b1 -> Set(100L),
    a2 -> Set(200L),
    b2 -> Set(300L),
    a3 -> Set(400L),
    b3 -> Set(500L),
    a4 -> Set(600L)
  )

  private def nts(factors: (String, Int)*): Replication =
    Replication.NetworkTopology(factors.toMap)

  test("NetworkTopologyStrategy spreads a DC's replicas across its racks first"):
    // a1 (r1, new rack), a2 (r1 again, no repeats allowed: 2 - 2 racks = 0), a3 (r2, new rack)
    assertEquals(names(twoDcs.replicas(nts("dc1" -> 2), Token(0))), List("a1", "a3"))
    assertEquals(names(twoDcs.replicas(nts("dc1" -> 2), Token(150))), List("a2", "a3"))

  test("NetworkTopologyStrategy repeats racks when the factor exceeds the rack count"):
    // from 450: b3 (dc2, not replicated), a4 (r2), wrap, a1 (r1), b1, a2 (r1, the one repeat)
    assertEquals(names(twoDcs.replicas(nts("dc1" -> 3), Token(450))), List("a4", "a1", "a2"))
    // dc2 has one rack: wanted = min(5, 3 nodes) = 3, repeats = 5 - 1 = 4
    assertEquals(names(twoDcs.replicas(nts("dc2" -> 5), Token(0))), List("b1", "b2", "b3"))

  test("NetworkTopologyStrategy fills all data centers in one walk, in the order nodes are met"):
    // a1 (dc1 r1), b1 (dc2 r1), a2 (dc1 r1 again: no repeat left), b2 (dc2: 2 - 1 rack = 1
    // repeat), a3 (dc1 r2)
    assertEquals(
      names(twoDcs.replicas(nts("dc1" -> 2, "dc2" -> 2), Token(0))),
      List("a1", "b1", "b2", "a3")
    )

  test("NetworkTopologyStrategy skips data centers with factor 0 or without nodes"):
    assertEquals(
      names(twoDcs.replicas(nts("dc1" -> 3, "dc2" -> 0), Token(450))),
      List("a4", "a1", "a2")
    )
    assertEquals(names(twoDcs.replicas(nts("dc1" -> 1, "dc3" -> 2), Token(150))), List("a2"))
    assertEquals(twoDcs.replicas(nts("dc3" -> 2), Token(150)), Nil)
    assertEquals(twoDcs.replicas(nts(), Token(150)), Nil)

  test("no replicas for other strategies or an empty ring"):
    assertEquals(twoDcs.replicas(Replication.Other("LocalStrategy"), Token(0)), Nil)
    val empty = ring()
    assert(empty.isEmpty)
    assert(!twoDcs.isEmpty)
    assertEquals(empty.replicas(Replication.Simple(3), Token(0)), Nil)
    val tokenless = ring(n1 -> Set.empty[Long])
    assert(tokenless.isEmpty)

  test("when two nodes claim a token, the one listed last owns it"):
    val claimed = ring(n1 -> Set(10L), n2 -> Set(10L))
    assertEquals(names(claimed.replicas(Replication.Simple(1), Token(5))), List("n2"))
    assertEquals(names(claimed.replicas(Replication.Simple(3), Token(5))), List("n2"))

  test("replication options with full or short class names"):
    val simpleFull = Map(
      "class"              -> "org.apache.cassandra.locator.SimpleStrategy",
      "replication_factor" -> "3"
    )
    assertEquals(Replication.parse(simpleFull), Replication.Simple(3))
    assertEquals(
      Replication.parse(Map("class" -> "SimpleStrategy", "replication_factor" -> "1")),
      Replication.Simple(1)
    )
    val ntsFull = Map(
      "class" -> "org.apache.cassandra.locator.NetworkTopologyStrategy",
      "dc1"   -> "3",
      "dc2"   -> "2"
    )
    assertEquals(Replication.parse(ntsFull), nts("dc1" -> 3, "dc2" -> 2))
    assertEquals(
      Replication.parse(Map("class" -> "NetworkTopologyStrategy")),
      Replication.NetworkTopology(Map.empty)
    )

  test("transient factors count all replicas; replication_factor is not a data center"):
    assertEquals(
      Replication.parse(Map("class" -> "SimpleStrategy", "replication_factor" -> "3/1")),
      Replication.Simple(3)
    )
    val options = Map(
      "class"              -> "NetworkTopologyStrategy",
      "replication_factor" -> "2",
      "dc1"                -> "5/2"
    )
    assertEquals(Replication.parse(options), nts("dc1" -> 5))

  test("other strategies and malformed options are Other"):
    val local = "org.apache.cassandra.locator.LocalStrategy"
    assertEquals(Replication.parse(Map("class" -> local)), Replication.Other(local))
    assertEquals(
      Replication.parse(Map("class" -> "EverywhereStrategy")),
      Replication.Other("EverywhereStrategy")
    )
    assertEquals(
      Replication.parse(Map("class" -> "SimpleStrategy")),
      Replication.Other("SimpleStrategy")
    )
    assertEquals(
      Replication.parse(Map("class" -> "SimpleStrategy", "replication_factor" -> "-1")),
      Replication.Other("SimpleStrategy")
    )
    assertEquals(
      Replication.parse(Map("class" -> "NetworkTopologyStrategy", "dc1" -> "three")),
      Replication.Other("NetworkTopologyStrategy")
    )
    assertEquals(
      Replication.parse(Map("class" -> "SimpleStrategy", "replication_factor" -> "3/x")),
      Replication.Other("SimpleStrategy")
    )
    assertEquals(Replication.parse(Map("dc1" -> "3")), Replication.Other(""))
