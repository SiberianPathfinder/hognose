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

package hognose.bench

import cats.effect.{IO, Resource}
import com.dimafeng.testcontainers.GenericContainer
import munit.Location
import hognose.cql.Session
import hognose.protocol.it.CassandraSuite

import scala.util.Try

/** Both drivers do the same work in every [[Workload]] call, against one Cassandra version: they
  * read the seeded rows, scan to the same checksum, read what the other driver wrote, and treat a
  * missing row alike. Every scenario runs with each of [[Settings.all]]. The benchmarks compare the
  * drivers on these calls, so these tests are what makes the comparison fair. Do not edit to make
  * an implementation pass.
  */
abstract class WorkloadGoldenScenarios(image: String, version: String)
    extends CassandraSuite(image, version):

  override val munitIOTimeout = scala.concurrent.duration.Duration(3, "min")

  override def afterContainersStart(containers: GenericContainer): Unit =
    super.afterContainersStart(containers)
    address.flatMap(Session.single[IO](_).use(Schema.create)).unsafeRunSync()(using munitIORuntime)

  /** A workload of each driver, in the order of [[Workload.Drivers]]. */
  private def both(settings: Settings): Resource[IO, (Workload, Workload)] =
    for
      contact  <- Resource.eval(address)
      hognose  <- Workload.open("hognose", contact, settings)
      datastax <- Workload.open("datastax", contact, settings)
    yield (hognose, datastax)

  /** Registers `body` once per [[Settings]], with its index for rows of its own. */
  private def scenario(name: String)(body: (Int, Workload, Workload) => Unit)(using
      Location
  ): Unit =
    Settings.all.zipWithIndex.foreach { (settings, index) =>
      test(s"[$version $settings] $name") {
        both(settings).use((s, d) => IO.blocking(body(index, s, d)))
      }
    }

  /** Runs `check` with each workload and its driver's name, for the failure message. */
  private def each(s: Workload, d: Workload)(check: (String, Workload) => Unit): Unit =
    Workload.Drivers.zip(List(s, d)).foreach(check.tupled)

  /** Rows nobody seeded: from [[Schema.KvRows]] up, 1000 per settings index. */
  private def fresh(index: Int, n: Int): Array[Int] =
    Array.tabulate(n)(Schema.KvRows + index * 1000 + _)

  scenario("both drivers read the seeded rows one by one and concurrently") { (_, s, d) =>
    val ids = Array.tabulate(256)(i => i * 37 % Schema.KvRows)
    each(s, d) { (name, w) =>
      List(0, 1, 4242, Schema.KvRows - 1).foreach { id =>
        assertEquals(w.readOne(id), Schema.valueOf(id), s"$name readOne($id)")
      }
      assertEquals(w.readMany(ids), ids.map(Schema.valueOf(_).length.toLong).sum, s"$name readMany")
    }
  }

  scenario("both drivers scan the wide partition to the same checksum") { (_, s, d) =>
    each(s, d)((name, w) => assertEquals(w.scan(0), Schema.expectedScan, s"$name scan"))
  }

  scenario("each driver reads what the other wrote") { (index, s, d) =>
    val ids                     = fresh(index, 300)
    val (byS, byD)              = (ids.take(150), ids.drop(150))
    def text(id: Int)           = s"written-$id-" + ("x" * (id % 50))
    def lengths(of: Array[Int]) = of.map(text(_).length.toLong).sum

    s.writeOne(byS.head, text(byS.head))
    assertEquals(d.readOne(byS.head), text(byS.head), "datastax reads hognose's writeOne")
    d.writeOne(byD.head, text(byD.head))
    assertEquals(s.readOne(byD.head), text(byD.head), "hognose reads datastax's writeOne")

    s.writeMany(byS, text)
    assertEquals(d.readMany(byS), lengths(byS), "datastax reads hognose's writeMany")
    d.writeMany(byD, text)
    assertEquals(s.readMany(byD), lengths(byD), "hognose reads datastax's writeMany")
  }

  scenario("a missing row fails readOne and counts 0 in readMany, with both drivers") {
    (index, s, d) =>
      // rows 900 and up of the settings' range are never written
      val missing = fresh(index, 1000).drop(900)
      val present = Array(0, 1, 2)
      each(s, d) { (name, w) =>
        assert(Try(w.readOne(missing.head)).isFailure, s"$name readOne of a missing row")
        assertEquals(
          w.readMany(present ++ missing),
          present.map(Schema.valueOf(_).length.toLong).sum,
          s"$name readMany"
        )
      }
  }

  scenario("the scan of a missing partition is empty, with both drivers") { (_, s, d) =>
    each(s, d)((name, w) => assertEquals(w.scan(-1), 0L, s"$name scan"))
  }

class Cassandra41Workload extends WorkloadGoldenScenarios("cassandra:4.1", "4.1")

class Cassandra50Workload extends WorkloadGoldenScenarios("cassandra:5.0", "5.0")
