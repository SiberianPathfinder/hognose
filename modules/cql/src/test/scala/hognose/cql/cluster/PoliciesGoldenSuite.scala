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

import com.comcast.ip4s.*
import hognose.core.*
import hognose.cql.cluster.RetryDecision.*
import hognose.protocol.Consistency
import hognose.protocol.message.{ErrorBody, ErrorKind, WriteType}

import scala.concurrent.duration.*

/** Query plans and retry decisions, worked out by hand from their scaladoc. */
class PoliciesGoldenSuite extends munit.FunSuite:

  private final case class N(name: String, dc: String)

  private val a1 = N("a1", "dc1")
  private val a2 = N("a2", "dc1")
  private val a3 = N("a3", "dc1")
  private val a4 = N("a4", "dc1")
  private val b1 = N("b1", "dc2")
  private val b2 = N("b2", "dc2")
  private val c1 = N("c1", "dc3")

  /** The nodes that are up; `a4` is down. Data centers deliberately interleaved. */
  private val up = Vector(b1, a1, c1, a2, b2, a3)

  private def plan(
      replicas: List[N] = Nil,
      counter: Long = 0,
      config: LoadBalancing = LoadBalancing(),
      localDc: String = "dc1"
  ): List[String] =
    LoadBalancing.plan[N](config, localDc, _.dc)(up, replicas, counter).map(_.name)

  test("the local data center in order, rotated by the counter"):
    assertEquals(plan(), List("a1", "a2", "a3"))
    assertEquals(plan(counter = 1), List("a2", "a3", "a1"))
    assertEquals(plan(counter = 4), List("a2", "a3", "a1"))
    assertEquals(plan(counter = -1), List("a3", "a1", "a2"))
    assertEquals(plan(counter = Long.MinValue), List("a2", "a3", "a1"))

  test("local replicas that are up come first, rotated separately"):
    assertEquals(plan(replicas = List(a3, b1, a1)), List("a3", "a1", "a2"))
    assertEquals(plan(replicas = List(a3, b1, a1), counter = 1), List("a1", "a3", "a2"))
    assertEquals(plan(replicas = List(a4, a2)), List("a2", "a1", "a3"))
    assertEquals(plan(replicas = List(b1, b2)), List("a1", "a2", "a3"))

  test("without token awareness the replicas are ignored"):
    val config = LoadBalancing(tokenAware = false)
    assertEquals(plan(replicas = List(a3), config = config), List("a1", "a2", "a3"))

  test("remote data centers end the plan, in name order, each rotated and cut"):
    val one = LoadBalancing(remoteNodesPerDatacenter = 1)
    assertEquals(plan(config = one), List("a1", "a2", "a3", "b1", "c1"))
    assertEquals(plan(config = one, counter = 1), List("a2", "a3", "a1", "b2", "c1"))
    assertEquals(
      plan(config = LoadBalancing(remoteNodesPerDatacenter = 5)),
      List("a1", "a2", "a3", "b1", "b2", "c1")
    )
    assertEquals(
      plan(replicas = List(b2, a2), config = one),
      List("a2", "a1", "a3", "b1", "c1")
    )

  test("a local data center without nodes leaves only remote nodes"):
    assertEquals(plan(localDc = "dc9"), Nil)
    assertEquals(
      plan(localDc = "dc9", config = LoadBalancing(remoteNodesPerDatacenter = 1)),
      List("a1", "b1", "c1")
    )
    assertEquals(
      LoadBalancing.plan[N](LoadBalancing(), "dc1", _.dc)(Vector.empty, List(a1), 3),
      Nil
    )

  // Retries

  private val remote = SocketAddress(ip"127.0.0.1", port"9042")

  private def server(kind: ErrorKind): Throwable =
    CassandraError(remote, ErrorBody(kind, "x"), None)

  private def decide(error: Throwable, idempotent: Boolean, retries: Int = 0): RetryDecision =
    RetryPolicy.default.decide(error, idempotent, retries)

  test(
    "read timeouts are retried once on the same node when enough replicas answered without data"
  ):
    val enough = server(ErrorKind.ReadTimeout(Consistency.Quorum, 2, 2, false))
    assertEquals(decide(enough, idempotent = false), RetrySame)
    assertEquals(decide(enough, idempotent = true), RetrySame)
    assertEquals(decide(enough, idempotent = true, retries = 1), Rethrow)
    assertEquals(
      decide(server(ErrorKind.ReadTimeout(Consistency.Quorum, 1, 2, false)), idempotent = true),
      Rethrow
    )
    assertEquals(
      decide(server(ErrorKind.ReadTimeout(Consistency.Quorum, 2, 2, true)), idempotent = true),
      Rethrow
    )

  test("write timeouts are retried once on the same node only for idempotent batch log writes"):
    val batchLog =
      server(ErrorKind.WriteTimeout(Consistency.Quorum, 1, 2, WriteType.BatchLog, None))
    assertEquals(decide(batchLog, idempotent = true), RetrySame)
    assertEquals(decide(batchLog, idempotent = false), Rethrow)
    assertEquals(decide(batchLog, idempotent = true, retries = 1), Rethrow)
    val simple = server(ErrorKind.WriteTimeout(Consistency.Quorum, 1, 2, WriteType.Simple, None))
    assertEquals(decide(simple, idempotent = true), Rethrow)

  test("unavailable is retried once on the next node, bootstrapping always"):
    val unavailable = server(ErrorKind.Unavailable(Consistency.Quorum, 2, 1))
    assertEquals(decide(unavailable, idempotent = false), RetryNext)
    assertEquals(decide(unavailable, idempotent = false, retries = 1), Rethrow)
    assertEquals(
      decide(server(ErrorKind.IsBootstrapping), idempotent = false, retries = 5),
      RetryNext
    )

  test("overloaded, server errors and broken connections go to the next node when idempotent"):
    val errors = List(
      server(ErrorKind.Overloaded),
      server(ErrorKind.ServerError),
      server(ErrorKind.TruncateError),
      ConnectionClosed(remote, None),
      HeartbeatFailed(remote, new RuntimeException("gone")),
      TooManyOrphans(remote, 3)
    )
    errors.foreach { error =>
      assertEquals(decide(error, idempotent = true, retries = 3), RetryNext, error.toString)
      assertEquals(decide(error, idempotent = false), Rethrow, error.toString)
    }

  test("a request that was never sent goes to the next node, idempotent or not"):
    val unsent = ConnectionClosed(remote, None, sent = false)
    assertEquals(decide(unsent, idempotent = false, retries = 3), RetryNext)

  test("failures, client timeouts and request errors are not retried"):
    val errors = List(
      server(ErrorKind.ReadFailure(Consistency.Quorum, 1, 2, 1, false, Map.empty)),
      server(ErrorKind.WriteFailure(Consistency.Quorum, 1, 2, 1, WriteType.Simple, Map.empty)),
      server(ErrorKind.SyntaxError),
      server(ErrorKind.Invalid),
      server(ErrorKind.Unauthorized),
      server(ErrorKind.AlreadyExists("ks", "t")),
      RequestTimeout(remote, 1.second),
      new RuntimeException("boom")
    )
    errors.foreach { error =>
      assertEquals(decide(error, idempotent = true), Rethrow, error.toString)
    }

  test("never retries"):
    val unavailable = server(ErrorKind.Unavailable(Consistency.Quorum, 2, 1))
    assertEquals(RetryPolicy.never.decide(unavailable, idempotent = true, retries = 0), Rethrow)
