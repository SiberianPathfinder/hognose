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

import cats.effect.{Deferred, Ref, Resource, Temporal}
import cats.effect.std.CountDownLatch
import cats.effect.syntax.all.*
import cats.syntax.all.*
import com.comcast.ip4s.{Host, SocketAddress}
import hognose.core.Connection

import scala.concurrent.duration.*

/** How long to wait before connecting again after failed attempts: `base` after the first failure,
  * doubling after each further one, at most `max`.
  */
final case class Backoff(base: FiniteDuration = 1.second, max: FiniteDuration = 60.seconds):
  /** The wait after `failures` consecutive failures (at least 1). */
  def delay(failures: Int): FiniteDuration =
    val doublings = math.min(math.max(failures - 1, 0), 30)
    // divides max rather than multiplying base first, which can overflow
    if base > max / (1L << doublings) then max else base * (1L << doublings)

/** The connections to one node: `size` slots, each keeping one connection open.
  *
  * Each slot connects in the background. When its connection closes, or an attempt fails, it waits
  * as [[Backoff]] says (counting failures since its last open connection) and tries again, until
  * the pool is released. [[reconnectNow]] cuts every wait short. Releasing the pool closes every
  * connection.
  */
private[cluster] final class NodePool[F[_]] private (
    val endpoint: SocketAddress[Host],
    open: Ref[F, Vector[Connection[F]]],
    counter: Ref[F, Long],
    wake: Ref[F, Deferred[F, Unit]],
    firstAttempts: CountDownLatch[F],
    onChange: F[Unit]
)(using F: Temporal[F]):

  /** Whether at least one connection is open. */
  def isUp: F[Boolean] = open.get.map(_.nonEmpty)

  /** An open connection, taken in turn; `None` when none is open. */
  def connection: F[Option[Connection[F]]] =
    (open.get, counter.getAndUpdate(_ + 1)).mapN { (connections, n) =>
      Option.when(connections.nonEmpty)(
        connections(Math.floorMod(n, connections.size.toLong).toInt)
      )
    }

  /** Every open connection. */
  def connections: F[List[Connection[F]]] = open.get.map(_.toList)

  /** Ends the current backoff waits: every slot without a connection tries again now. */
  def reconnectNow: F[Unit] =
    Deferred[F, Unit].flatMap(next => wake.getAndSet(next).flatMap(_.complete(()).void))

  /** Completes when every slot has made its first attempt, whether it connected or not. */
  def ready: F[Unit] = firstAttempts.await

  /** Waits `delay`, or less when [[reconnectNow]] is called meanwhile. */
  private def pause(delay: FiniteDuration): F[Unit] =
    wake.get.flatMap(woken => F.race(F.sleep(delay), woken.get).void)

  /** One slot, forever: connect, hold the connection until it closes, wait, connect again. The
    * first attempt counts down [[ready]]; `onUp` runs when the pool goes from no connection to one.
    */
  private def slot(
      connect: Resource[F, Connection[F]],
      backoff: Backoff,
      onUp: Connection[F] => F[Unit]
  ): F[Unit] =
    def attempt(failures: Int, first: Boolean): F[Unit] =
      val counted = if first then firstAttempts.release else F.unit
      connect.attempt
        .use {
          case Right(connection) =>
            val hold = open.modify(cs => (cs :+ connection, cs.isEmpty)).flatMap { wasDown =>
              onChange *> counted *> onUp(connection).attempt.start.whenA(
                wasDown
              ) *> connection.closed.void
            }
            hold.guarantee(open.update(_.filterNot(_ eq connection)) *> onChange).as(true)
          case Left(_) => counted.as(false)
        }
        .flatMap { connected =>
          val next = if connected then 1 else failures + 1
          pause(backoff.delay(next)) *> attempt(next, first = false)
        }
    attempt(0, first = true)

private[cluster] object NodePool:

  /** Starts `size` slots (at least 1) connecting to `endpoint` with `connect`. `onUp(connection)`
    * runs in the background, its failure ignored, whenever the pool gets its first connection after
    * having none, the very first one included. `onChange` runs after every change of the open
    * connections, before [[NodePool.ready]] completes; it must not fail.
    */
  def apply[F[_]: Temporal](
      endpoint: SocketAddress[Host],
      size: Int,
      backoff: Backoff,
      connect: Resource[F, Connection[F]],
      onUp: Connection[F] => F[Unit],
      onChange: F[Unit]
  ): Resource[F, NodePool[F]] =
    val slots = math.max(size, 1)
    for
      open    <- Resource.eval(Ref[F].of(Vector.empty[Connection[F]]))
      counter <- Resource.eval(Ref[F].of(0L))
      wake    <- Resource.eval(Deferred[F, Unit].flatMap(Ref[F].of(_)))
      latch   <- Resource.eval(CountDownLatch[F](slots))
      pool = new NodePool[F](endpoint, open, counter, wake, latch, onChange)
      _ <- List.fill(slots)(pool.slot(connect, backoff, onUp).background).sequence_
    yield pool
