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

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import com.comcast.ip4s.*
import fs2.Stream
import hognose.core.{Compression, Connection}
import hognose.core.net.RequestOptions
import hognose.protocol.ProtocolVersion
import hognose.protocol.frame.FrameBody
import hognose.protocol.message.{EventBody, Request, Response}

import scala.concurrent.duration.*

/** The node pool with fake connections in virtual time: slots, backoff, reconnecting, `onUp`. */
class NodePoolGoldenSuite extends munit.CatsEffectSuite:

  private val endpoint = SocketAddress(host"node1", port"9042")

  /** A connection that does nothing but close when told to. */
  private final class FakeConnection(val id: Int, done: Deferred[IO, Option[Throwable]])
      extends Connection[IO]:
    def remote: SocketAddress[IpAddress]     = SocketAddress(ip"10.0.0.1", port"9042")
    def version: ProtocolVersion             = ProtocolVersion.V4
    def supported: Map[String, List[String]] = Map.empty
    def compression: Option[Compression]     = None
    def send(request: Request, options: RequestOptions): IO[FrameBody[Response]] =
      IO.raiseError(new UnsupportedOperationException("fake"))
    def ask(request: Request, options: RequestOptions): IO[Response] =
      IO.raiseError(new UnsupportedOperationException("fake"))
    def askFrame(request: Request, options: RequestOptions): IO[FrameBody[Response]] =
      IO.raiseError(new UnsupportedOperationException("fake"))
    def events: Stream[IO, EventBody]                          = Stream.empty
    def eventSubscription: Resource[IO, Stream[IO, EventBody]] = Resource.pure(Stream.empty)
    def closed: IO[Option[Throwable]]                          = done.get
    def inFlight: IO[Int]                                      = IO.pure(0)
    def close: IO[Unit] = done.complete(Some(new RuntimeException("closed"))).void

  /** What the fake `connect` saw: attempt times, and the connections opened and released. */
  private final case class Log(
      attempts: Vector[FiniteDuration] = Vector.empty,
      opened: Vector[FakeConnection] = Vector.empty,
      released: Vector[Int] = Vector.empty,
      ups: Vector[Int] = Vector.empty
  )

  /** A `connect` that fails while `failing` holds, and otherwise opens a new fake connection. */
  private def connector(
      log: Ref[IO, Log],
      failing: Ref[IO, Boolean]
  ): Resource[IO, Connection[IO]] =
    Resource
      .make(
        IO.monotonic.flatMap(now => log.update(l => l.copy(attempts = l.attempts :+ now))) *>
          failing.get.flatMap { fail =>
            if fail then IO.raiseError(new RuntimeException("refused"))
            else
              Deferred[IO, Option[Throwable]].flatMap { done =>
                log.modify { l =>
                  val c = new FakeConnection(l.opened.size, done)
                  (l.copy(opened = l.opened :+ c), c)
                }
              }
          }
      )(c => log.update(l => l.copy(released = l.released :+ c.id)))
      .widen[Connection[IO]]

  private def onUp(log: Ref[IO, Log]): Connection[IO] => IO[Unit] = {
    case c: FakeConnection => log.update(l => l.copy(ups = l.ups :+ c.id))
    case _                 => IO.unit
  }

  private val backoff = Backoff(base = 1.second, max = 4.seconds)

  private def run[A](failingAtStart: Boolean, size: Int)(
      body: (NodePool[IO], Ref[IO, Log], Ref[IO, Boolean]) => IO[A]
  ): IO[A] =
    TestControl.executeEmbed(
      for
        log     <- Ref[IO].of(Log())
        failing <- Ref[IO].of(failingAtStart)
        result <- NodePool[IO](endpoint, size, backoff, connector(log, failing), onUp(log), IO.unit)
          .use(pool => body(pool, log, failing))
      yield result
    )

  test("backoff doubles from base up to max"):
    val b = Backoff(base = 1.second, max = 60.seconds)
    assertEquals(
      List(0, 1, 2, 3, 6, 7, 100).map(b.delay),
      List(1, 1, 2, 4, 32, 60, 60).map(_.seconds)
    )

  test("backoff does not overflow however long the base"):
    val max = 1.hour
    assertEquals(Backoff(base = 10.seconds, max).delay(31), max)
    assertEquals(Backoff(base = 365.days, max = 36500.days).delay(100), 36500.days)

  test("a pool opens one connection per slot and hands them out in turn"):
    run(failingAtStart = false, size = 2) { (pool, log, _) =>
      for
        _     <- pool.ready
        up    <- pool.isUp
        all   <- pool.connections
        picks <- List.fill(4)(pool.connection).sequence
        _     <- IO.sleep(10.millis) // onUp runs in the background
        l     <- log.get
      yield
        assert(up)
        assertEquals(all.size, 2)
        val ids = picks.flatten.collect { case c: FakeConnection => c.id }
        assertEquals(ids.size, 4)
        assertEquals(ids.toSet, Set(0, 1))
        assertEquals(ids(0), ids(2))
        assertNotEquals(ids(0), ids(1))
        assertEquals(l.ups.size, 1)
    }

  test("a node that refuses connections is retried with backoff and is ready after one attempt"):
    run(failingAtStart = true, size = 1) { (pool, log, _) =>
      for
        _        <- pool.ready
        up       <- pool.isUp
        none     <- pool.connection
        _        <- IO.sleep(12.seconds)
        attempts <- log.get.map(_.attempts)
      yield
        assert(!up)
        assertEquals(none, None)
        // 0, then +1, +2, +4, +4 (max)
        assertEquals(attempts, Vector(0, 1, 3, 7, 11).map(_.seconds))
    }

  test("a closed connection is dropped and replaced after the base delay; onUp runs again"):
    run(failingAtStart = false, size = 1) { (pool, log, _) =>
      for
        _     <- pool.ready
        first <- log.get.map(_.opened.head)
        _     <- IO.sleep(5.seconds) *> first.close
        _     <- IO.sleep(100.millis)
        down  <- pool.isUp
        _     <- IO.sleep(1.second)
        up    <- pool.isUp
        l     <- log.get
      yield
        assert(!down)
        assert(up)
        assertEquals(l.attempts, Vector(0.seconds, 6.seconds))
        assertEquals(l.released, Vector(0))
        assertEquals(l.ups, Vector(0, 1))
    }

  test("onUp runs only when the pool had no connection"):
    run(failingAtStart = false, size = 3) { (pool, log, _) =>
      for
        _      <- pool.ready
        opened <- log.get.map(_.opened)
        _      <- opened.head.close
        _      <- IO.sleep(2.seconds)
        l      <- log.get
      yield
        assertEquals(l.opened.size, 4)
        assertEquals(l.ups.size, 1)
    }

  test("reconnectNow cuts the wait short"):
    run(failingAtStart = true, size = 1) { (pool, log, failing) =>
      for
        _        <- pool.ready
        _        <- IO.sleep(500.millis)
        _        <- failing.set(false)
        _        <- pool.reconnectNow
        _        <- IO.sleep(10.millis)
        up       <- pool.isUp
        attempts <- log.get.map(_.attempts)
      yield
        assert(up)
        assertEquals(attempts, Vector(0.seconds, 500.millis))
    }

  test("releasing the pool releases every connection"):
    TestControl.executeEmbed(
      for
        log     <- Ref[IO].of(Log())
        failing <- Ref[IO].of(false)
        _       <- NodePool[IO](endpoint, 2, backoff, connector(log, failing), onUp(log), IO.unit)
          .use(_.ready)
        l <- log.get
      yield assertEquals(l.released.toSet, Set(0, 1))
    )

  test("onChange follows every change: opened, closed, replaced, released"):
    TestControl.executeEmbed(
      for
        log     <- Ref[IO].of(Log())
        failing <- Ref[IO].of(false)
        changes <- Ref[IO].of(0)
        seen    <- NodePool[IO](
          endpoint,
          1,
          backoff,
          connector(log, failing),
          onUp(log),
          changes.update(_ + 1)
        ).use { pool =>
          for
            _        <- pool.ready
            opened   <- changes.get
            _        <- log.get.flatMap(_.opened.head.close) *> IO.sleep(100.millis)
            closed   <- changes.get
            _        <- IO.sleep(1.second)
            replaced <- changes.get
          yield List(opened, closed, replaced)
        }
        released <- changes.get
      yield assertEquals(seen :+ released, List(1, 2, 3, 4))
    )
