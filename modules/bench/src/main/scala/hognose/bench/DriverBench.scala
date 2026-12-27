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
import cats.effect.unsafe.implicits.global
import com.comcast.ip4s.{Host, SocketAddress}
import org.openjdk.jmh.annotations.*
import hognose.protocol.ProtocolVersion

import java.util.concurrent.TimeUnit
import scala.compiletime.uninitialized

/** hognose against the DataStax java-driver on the same [[Workload]], against the node that
  * [[Main]] starts and seeds (its address in the system property [[DriverBench.ContactProperty]]).
  * Every result is in operations per second: requests for `readOne`, `writeOne`, `readMany` and
  * `writeMany` (these with [[DriverBench.Concurrency]] requests in flight), rows for `scan`.
  *
  * `readOne` and `writeOne` send one request at a time, so they measure the latency of a request
  * (and, for hognose, of running an `IO` from outside one). The others measure how much work a
  * driver gets through a single connection, where the node is usually the limit.
  */
@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.Throughput))
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 5, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1, jvmArgsAppend = Array("-Xms1g", "-Xmx1g"))
class DriverBench:

  @Param(Array("hognose", "datastax"))
  var driver: String = uninitialized

  @Param(Array("v5"))
  var protocol: String = uninitialized

  @Param(Array("none", "lz4"))
  var compression: String = uninitialized

  private var workload: Workload         = uninitialized
  private var release: IO[Unit]          = uninitialized
  private var values: Int => String      = uninitialized
  private var batches: Array[Array[Int]] = uninitialized
  private var nextRow: Int               = 0
  private var nextGroup: Int             = 0

  @Setup(Level.Trial)
  def setup(): Unit =
    val version = protocol match
      case "v4"  => ProtocolVersion.V4
      case "v5"  => ProtocolVersion.V5
      case other => sys.error(s"protocol must be v4 or v5, not $other")
    val settings        = Settings(version, lz4 = compression == "lz4")
    val (opened, close) =
      Workload.open(driver, DriverBench.contact, settings).allocated.unsafeRunSync()
    workload = opened
    release = close
    val seeded = Array.tabulate(Schema.KvRows)(Schema.valueOf)
    values = seeded(_)
    // the ids in a scattered order, so that consecutive requests hit different rows
    val ids = Array.tabulate(Schema.KvRows)(i => (i.toLong * 7919L % Schema.KvRows).toInt)
    batches =
      ids.grouped(DriverBench.Concurrency).filter(_.length == DriverBench.Concurrency).toArray
    if workload.readOne(1) != Schema.valueOf(1) then
      sys.error(s"the keyspace ${Schema.Keyspace} is not seeded; run the benchmarks through Main")

  @TearDown(Level.Trial)
  def tearDown(): Unit = release.unsafeRunSync()

  private def nextId(): Int =
    nextRow = (nextRow + 7919) % Schema.KvRows
    nextRow

  private def nextBatch(): Array[Int] =
    nextGroup = (nextGroup + 1) % batches.length
    batches(nextGroup)

  @Benchmark
  def readOne(): String = workload.readOne(nextId())

  @Benchmark
  def writeOne(): Unit =
    val id = nextId()
    workload.writeOne(id, values(id))

  @Benchmark
  @OperationsPerInvocation(DriverBench.Concurrency)
  def readMany(): Long = workload.readMany(nextBatch())

  @Benchmark
  @OperationsPerInvocation(DriverBench.Concurrency)
  def writeMany(): Unit = workload.writeMany(nextBatch(), values)

  @Benchmark
  @OperationsPerInvocation(Schema.WideRows)
  def scan(): Long = workload.scan(0)

object DriverBench:

  /** Requests in flight in `readMany` and `writeMany`. */
  final val Concurrency = 128

  /** The `host:port` of the node, which [[Main]] passes to the JMH forks. */
  final val ContactProperty = "hognose.bench.contact"

  private def contact: SocketAddress[Host] =
    sys.props
      .get(ContactProperty)
      .flatMap(SocketAddress.fromString)
      .getOrElse(sys.error(s"no node in -D$ContactProperty; run the benchmarks through Main"))
