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
import org.scalacheck.{Arbitrary, Gen}
import org.scalacheck.Prop.forAll
import hognose.protocol.{Generators, Value}

/** Invariants of replica placement over random rings, and of routing keys and tokens, that hold
  * whatever the layout. The exact placements are in [[TokenRingGoldenSuite]].
  */
class TokenRingPropertySuite extends ScalaCheckSuite:

  /** Nodes are the ids `0 until count`; even ids are in `dc0`, odd ones in `dc1`; racks cycle
    * through `r0`, `r1`, `r2`.
    */
  private def dc(id: Int): String = s"dc${id % 2}"

  private def rack(id: Int): String = s"r${id % 3}"

  /** A ring of `count` nodes, where each claim gives a distinct token to the node `owner`. */
  private final case class Layout(count: Int, claims: List[(Long, Int)])

  private val layout: Gen[Layout] =
    for
      count  <- Gen.choose(1, 8)
      tokens <- Gen.listOf(Arbitrary.arbLong.arbitrary).map(_.distinct)
      owners <- Gen.listOfN(tokens.size, Gen.choose(0, count - 1))
    yield Layout(count, tokens.zip(owners))

  private val probe: Gen[Long] = Arbitrary.arbLong.arbitrary

  /** The node claims of `ids`, one entry per node (possibly with no tokens). */
  private def nodesOf(claims: List[(Long, Int)], ids: List[Int]): List[(Int, Set[Token])] =
    ids.map(id => id -> claims.collect { case (token, owner) if owner == id => Token(token) }.toSet)

  private def ringOf(l: Layout): TokenRing[Int] =
    TokenRing(nodesOf(l.claims, (0 until l.count).toList))(dc, rack)

  /** The owner of `token` by the ring's rule: the node of the first claim at or after it, else the
    * node of the first claim.
    */
  private def ownerOf(l: Layout, token: Long): Option[Int] =
    val sorted = l.claims.sortBy(_._1)
    sorted.find(_._1 >= token).orElse(sorted.headOption).map(_._2)

  property("the ring is empty exactly when no node has a token"):
    forAll(layout)(l => ringOf(l).isEmpty == l.claims.isEmpty)

  property("simple replicas are distinct, on the ring, and min(factor, nodes) of them"):
    forAll(layout, Gen.choose(0, 6), probe) { (l, factor, token) =>
      val replicas = ringOf(l).replicas(Replication.Simple(factor), Token(token))
      val nodes    = l.claims.map(_._2).distinct
      l.claims.isEmpty || (
        replicas.distinct == replicas &&
          replicas.forall(nodes.contains) &&
          replicas.size == math.min(factor, nodes.size)
      )
    }

  property("simple replicas start with the owner of the token"):
    forAll(layout, Gen.choose(1, 6), probe) { (l, factor, token) =>
      val replicas = ringOf(l).replicas(Replication.Simple(factor), Token(token))
      l.claims.isEmpty || replicas.headOption == ownerOf(l, token)
    }

  property("network topology gives min(factor, nodes of the DC) distinct replicas per DC"):
    forAll(layout, Gen.choose(0, 4), Gen.choose(0, 4), probe) { (l, dc0, dc1, token) =>
      val replication = Replication.NetworkTopology(Map("dc0" -> dc0, "dc1" -> dc1))
      val replicas    = ringOf(l).replicas(replication, Token(token))
      val nodes       = l.claims.map(_._2).distinct
      l.claims.isEmpty || (
        replicas.distinct == replicas &&
          replicas.forall(nodes.contains) &&
          List("dc0" -> dc0, "dc1" -> dc1).forall { (name, factor) =>
            replicas.count(dc(_) == name) == math.min(factor, nodes.count(dc(_) == name))
          }
      )
    }

  property("the replicas do not depend on the order the nodes are listed in"):
    forAll(layout, Gen.choose(0, 4), Gen.choose(0, 4), probe, Arbitrary.arbInt.arbitrary) {
      (l, dc0, dc1, token, seed) =>
        val ids        = (0 until l.count).toList
        val shuffled   = scala.util.Random(seed.toLong).shuffle(ids)
        val forward    = TokenRing(nodesOf(l.claims, ids))(dc, rack)
        val reordered  = TokenRing(nodesOf(l.claims, shuffled))(dc, rack)
        val strategies = List(
          Replication.Simple(dc0 + dc1),
          Replication.NetworkTopology(Map("dc0" -> dc0, "dc1" -> dc1))
        )
        strategies.forall(s =>
          forward.replicas(s, Token(token)) == reordered.replicas(s, Token(token))
        )
    }

  property("a composite routing key is the sum of each component's length plus 3"):
    forAll(Gen.choose(2, 5).flatMap(n => Gen.listOfN(n, Generators.byteVector))) { parts =>
      val indices = parts.indices.toList.reverse
      val values  = parts.map(bytes => Value.Present(bytes))
      RoutingKey.of(indices, values).map(_.size) == Some(parts.map(_.size + 3L).sum)
    }

  property("the token of a non-empty key is never the minimum token"):
    forAll(Generators.byteVector) { key =>
      key.isEmpty || Token.of(key).value != Long.MinValue
    }

  property("a token parses back from its decimal text"):
    forAll(Generators.byteVector) { key =>
      val token = Token.of(key)
      Token.parse(token.value.toString) == Some(token)
    }
