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
import org.openjdk.jmh.infra.BenchmarkParams
import hognose.protocol.ProtocolVersion

import java.io.{BufferedReader, InputStreamReader, PrintWriter}
import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeUnit
import scala.compiletime.uninitialized

/** The [[Workload]]s of both drivers against a [[FakeNode]] over TCP on loopback, with no Docker
  * and no Cassandra: what each driver's client side costs once the node answers at a known pace.
  * Protocol v5 unless `-p protocol=v4`, no compression. Results are in operations per second as in
  * [[DriverBench]].
  *
  * `serviceMicros` is how long the node spends on each EXECUTE: at 0 it answers what it reads at
  * once, so the result is bound by the clients (and the node's own work, the same for both); at 50
  * its responses to a batch of 128 spread over about 6.4 ms, as those of the remote node do (6.7
  * ms), and arrive in pieces.
  *
  * After each iteration the node's count of the batches is printed, as `fake node: <n> batches,
  * turnaround <µs>, span <µs>`: the turnaround is the mean time from the last response of a batch
  * to the first request of the next, the client's work between batches, which a proxy between
  * driver and node showed to be where hognose loses to the DataStax driver over a network. A batch
  * is 128 requests for `readMany`, one for `readOne`, one page for `scan`.
  *
  * The node reads and writes with hognose's own transport, so a change there speeds up the node as
  * well as the client. To compare two versions of the client, give both the same node: the class
  * path of one build in the system property `hognose.bench.node`.
  *
  * {{{
  * sbt "bench/Jmh/run LoopbackBench"
  * sbt "bench/Jmh/run -p serviceMicros=50 LoopbackBench.readMany"
  * }}}
  */
@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.Throughput))
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 5, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1, jvmArgsAppend = Array("-Xms1g", "-Xmx1g"))
class LoopbackBench:

  @Param(Array("hognose", "datastax", "datastax-io"))
  var driver: String = uninitialized

  @Param(Array("0", "50"))
  var serviceMicros: String = uninitialized

  @Param(Array("v5"))
  var protocol: String = uninitialized

  private var node: Process              = uninitialized
  private var commands: PrintWriter      = uninitialized
  private var replies: BufferedReader    = uninitialized
  private var workload: Workload         = uninitialized
  private var release: IO[Unit]          = uninitialized
  private var batches: Array[Array[Int]] = uninitialized
  private var nextRow: Int               = 0
  private var nextGroup: Int             = 0

  @Setup(Level.Trial)
  def setup(): Unit =
    val java = s"${System.getProperty("java.home")}/bin/java"
    node = new ProcessBuilder(
      java,
      "-Xms512m",
      "-Xmx512m",
      "-cp",
      System.getProperty("hognose.bench.node", System.getProperty("java.class.path")),
      "hognose.bench.FakeNode",
      serviceMicros
    ).redirectError(ProcessBuilder.Redirect.INHERIT).start()
    commands = new PrintWriter(node.getOutputStream, true, StandardCharsets.UTF_8)
    replies = new BufferedReader(new InputStreamReader(node.getInputStream, StandardCharsets.UTF_8))
    val port    = reply().stripPrefix("port ").toInt
    val contact = SocketAddress.fromString(s"127.0.0.1:$port").getOrElse(sys.error(s"port $port"))
    val version = protocol match
      case "v4"  => ProtocolVersion.V4
      case "v5"  => ProtocolVersion.V5
      case other => sys.error(s"protocol must be v4 or v5, not $other")
    val (opened, close) =
      Workload
        .open(driver, contact: SocketAddress[Host], Settings(version, lz4 = false))
        .allocated
        .unsafeRunSync()
    workload = opened
    release = close
    val ids = Array.tabulate(Schema.KvRows)(i => (i.toLong * 7919L % Schema.KvRows).toInt)
    batches =
      ids.grouped(DriverBench.Concurrency).filter(_.length == DriverBench.Concurrency).toArray
    if workload.readOne(1) != Schema.valueOf(1) then sys.error("the fake node answered wrong")
    if workload.scan(0) != Schema.expectedScan then sys.error("the fake node paged wrong")

  @TearDown(Level.Trial)
  def tearDown(): Unit =
    try release.unsafeRunSync()
    finally
      commands.close()
      node.destroy()
      node.waitFor(10, TimeUnit.SECONDS): Unit

  @Setup(Level.Iteration)
  def resetNode(params: BenchmarkParams): Unit =
    val batch = if params.getBenchmark.endsWith(".readMany") then DriverBench.Concurrency else 1
    commands.println(s"reset $batch")
    reply(): Unit

  @TearDown(Level.Iteration)
  def reportNode(): Unit =
    commands.println("stats")
    reply().split(' ').toList match
      case "stats" :: count :: turnaround :: span :: Nil =>
        println(s"fake node: $count batches, turnaround $turnaround µs, span $span µs")
      case other => println(s"fake node: ${other.mkString(" ")}")

  /** The node's next line of output; fails if it exited. */
  private def reply(): String =
    Option(replies.readLine()).getOrElse(sys.error("the fake node exited"))

  private def nextId(): Int =
    nextRow = (nextRow + 7919) % Schema.KvRows
    nextRow

  private def nextBatch(): Array[Int] =
    nextGroup = (nextGroup + 1) % batches.length
    batches(nextGroup)

  @Benchmark
  def readOne(): String = workload.readOne(nextId())

  @Benchmark
  @OperationsPerInvocation(DriverBench.Concurrency)
  def readMany(): Long = workload.readMany(nextBatch())

  @Benchmark
  @OperationsPerInvocation(Schema.WideRows)
  def scan(): Long = workload.scan(0)
