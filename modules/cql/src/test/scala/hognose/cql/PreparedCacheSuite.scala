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

package hognose.cql

import cats.effect.{IO, Outcome, Ref}
import cats.syntax.all.*
import scodec.bits.*

import java.util.concurrent.CancellationException
import scala.concurrent.duration.*

/** The prepared cache without a server: hits, deduplication, failures, cancellation, invalidation,
  * replacement and eviction.
  */
class PreparedCacheSuite extends munit.CatsEffectSuite:

  private def statement(id: ByteVector): PreparedStatement =
    PreparedStatement(id, None, Nil, Nil, Nil)

  private def key(text: String): PreparedCache.Key = PreparedCache.Key(text, None)

  /** A prepare that counts its runs and answers with `id`. */
  private def counting(count: Ref[IO, Int], id: ByteVector): IO[PreparedStatement] =
    count.update(_ + 1).as(statement(id))

  test("a cached statement is not prepared again"):
    for
      cache  <- PreparedCache[IO](8)
      count  <- Ref[IO].of(0)
      first  <- cache.get(key("q"))(counting(count, hex"01"))
      second <- cache.get(key("q"))(counting(count, hex"02"))
      runs   <- count.get
    yield
      assertEquals(second, first)
      assertEquals(runs, 1)

  test("concurrent gets of a new statement share one prepare"):
    for
      cache <- PreparedCache[IO](8)
      count <- Ref[IO].of(0)
      prepare = IO.sleep(50.millis) *> counting(count, hex"01")
      results <- (1 to 50).toList.parTraverse(_ => cache.get(key("q"))(prepare))
      runs    <- count.get
    yield
      assertEquals(runs, 1)
      assertEquals(results.toSet, Set(statement(hex"01")))

  test("a failing prepare is not cached and the next get tries again"):
    val failing: IO[PreparedStatement] =
      IO.raiseError[PreparedStatement](new RuntimeException("boom"))
    for
      cache  <- PreparedCache[IO](8)
      count  <- Ref[IO].of(0)
      failed <- cache.get(key("q"))(count.update(_ + 1) *> failing).attempt
      size   <- cache.size
      next   <- cache.get(key("q"))(counting(count, hex"01"))
      runs   <- count.get
    yield
      assert(failed.left.exists(_.getMessage == "boom"), failed)
      assertEquals(size, 0)
      assertEquals(next, statement(hex"01"))
      assertEquals(runs, 2)

  test("a cancelled prepare fails its waiters with CancellationException and is tried again"):
    for
      cache   <- PreparedCache[IO](8)
      count   <- Ref[IO].of(0)
      runner  <- cache.get(key("q"))(IO.never[PreparedStatement]).start
      _       <- IO.sleep(50.millis)
      waiter  <- cache.get(key("q"))(IO.never[PreparedStatement]).start
      _       <- IO.sleep(50.millis)
      _       <- runner.cancel
      outcome <- waiter.join
      next    <- cache.get(key("q"))(counting(count, hex"01"))
      runs    <- count.get
    yield
      outcome match
        case Outcome.Errored(error) =>
          assert(error.isInstanceOf[CancellationException], error)
        case other => fail(s"expected the waiter to fail, got $other")
      assertEquals(next, statement(hex"01"))
      assertEquals(runs, 1)

  test("a get cancelled at any moment does not leave an entry that hangs"):
    PreparedCache[IO](4000).flatMap { cache =>
      (1 to 2000).toList
        .parTraverse_ { i =>
          val get = cache.get(key(s"q$i"))(IO.pure(statement(hex"01")))
          get.start.flatMap(_.cancel) *> get
        }
        .timeout(20.seconds)
    }

  test("invalidate drops the statement only when the id matches"):
    for
      cache <- PreparedCache[IO](8)
      count <- Ref[IO].of(0)
      _     <- cache.get(key("q"))(counting(count, hex"01"))
      _     <- cache.invalidate(key("q"), hex"02")
      kept  <- cache.get(key("q"))(counting(count, hex"09"))
      runs1 <- count.get
      _     <- cache.invalidate(key("q"), hex"01")
      fresh <- cache.get(key("q"))(counting(count, hex"02"))
      runs2 <- count.get
    yield
      assertEquals(kept, statement(hex"01"))
      assertEquals(runs1, 1)
      assertEquals(fresh, statement(hex"02"))
      assertEquals(runs2, 2)

  test("replace swaps the statement only when the id matches"):
    val changed = statement(hex"01").copy(resultMetadataId = Some(hex"bb"))
    for
      cache <- PreparedCache[IO](8)
      _     <- cache.get(key("q"))(IO.pure(statement(hex"01")))
      _     <- cache.replace(key("q"), statement(hex"02").copy(resultMetadataId = Some(hex"cc")))
      unchanged <- cache.get(key("q"))(IO.never[PreparedStatement])
      _         <- cache.replace(key("q"), changed)
      swapped   <- cache.get(key("q"))(IO.never[PreparedStatement])
    yield
      assertEquals(unchanged, statement(hex"01"))
      assertEquals(swapped, changed)

  test("beyond maxSize the least recently used statement is dropped"):
    for
      cache  <- PreparedCache[IO](2)
      count  <- Ref[IO].of(0)
      _      <- cache.get(key("a"))(counting(count, hex"01"))
      _      <- cache.get(key("b"))(counting(count, hex"02"))
      _      <- cache.get(key("a"))(counting(count, hex"03"))
      _      <- cache.get(key("c"))(counting(count, hex"04"))
      size   <- cache.size
      _      <- cache.get(key("a"))(counting(count, hex"05"))
      afterA <- count.get
      _      <- cache.get(key("b"))(counting(count, hex"06"))
      runs   <- count.get
    yield
      assertEquals(size, 2)
      assertEquals(afterA, 3)
      assertEquals(runs, 4)
