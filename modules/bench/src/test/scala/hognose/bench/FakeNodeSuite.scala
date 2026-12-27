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

import cats.effect.IO
import com.comcast.ip4s.SocketAddress
import munit.CatsEffectSuite
import hognose.protocol.ProtocolVersion

import scala.concurrent.duration.*

/** [[FakeNode]] serves the workloads of both drivers with the data of [[Schema]], so that
  * [[LoopbackBench]] measures what it says, and counts their batches.
  */
class FakeNodeSuite extends CatsEffectSuite:

  override val munitIOTimeout: Duration = 120.seconds

  private val batch = Array.range(0, DriverBench.Concurrency)

  for
    driver  <- Workload.Drivers
    version <- List(ProtocolVersion.V4, ProtocolVersion.V5)
  do
    test(s"$driver $version reads kv rows and scans wide through the fake node") {
      val stats = new FakeNode.Stats
      FakeNode
        .listen(serviceMicros = 50, stats)
        .flatMap { port =>
          val contact = SocketAddress.fromString(s"127.0.0.1:$port").get
          Workload.open(driver, contact, Settings(version, lz4 = false))
        }
        .use { workload =>
          IO.blocking {
            assertEquals(workload.readOne(7), Schema.valueOf(7))
            stats.reset(DriverBench.Concurrency)
            val read = List.fill(3)(workload.readMany(batch))
            // the node counts a response after writing it, maybe after the client has read it
            val seen = Iterator
              .continually(stats.report)
              .tapEach(_ => Thread.sleep(10))
              .take(100)
              .find(_.startsWith("stats 3 "))
              .getOrElse(stats.report)
            assertEquals(workload.scan(0), Schema.expectedScan)
            (read, seen)
          }
        }
        .map { (read, seen) =>
          assertEquals(read, List.fill(3)(DriverBench.Concurrency.toLong * Schema.ValueLength))
          seen.split(' ').toList match
            case "stats" :: batches :: turnaround :: span :: Nil =>
              assertEquals(batches, "3")
              assert(turnaround.toDouble > 0, seen)
              // 128 requests of 50 µs each, one after another
              assert(span.toDouble >= 128 * 50, seen)
            case _ => fail(s"unexpected report $seen")
        }
    }
