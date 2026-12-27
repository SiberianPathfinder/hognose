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
import org.openjdk.jmh.runner.Runner
import org.openjdk.jmh.runner.options.{CommandLineOptions, OptionsBuilder}
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName
import hognose.cql.Session

import java.time.Duration
import scala.jdk.CollectionConverters.*

/** Runs the JMH benchmarks against one Cassandra node, which it starts in Docker (the image in
  * `HOGNOSE_BENCH_IMAGE`, `cassandra:5.0` by default) unless `HOGNOSE_BENCH_CONTACT` names a
  * running one as `host:port`. It seeds [[Schema]] before the benchmarks start. The arguments are
  * those of JMH, e.g.
  * {{{
  * sbt "bench/Jmh/runMain hognose.bench.Main -p protocol=v4,v5 -p compression=none readOne"
  * }}}
  */
object Main:

  def main(args: Array[String]): Unit =
    val options = new CommandLineOptions(args*)
    sys.env.get("HOGNOSE_BENCH_CONTACT") match
      case Some(contact) => run(options, parse(contact))
      case None          =>
        val image     = sys.env.getOrElse("HOGNOSE_BENCH_IMAGE", "cassandra:5.0")
        val container = node(image)
        container.start()
        try run(options, parse(s"${container.getHost}:${container.getMappedPort(9042)}"))
        finally container.stop()

  private def parse(contact: String): SocketAddress[Host] =
    SocketAddress
      .fromString(contact)
      .getOrElse(sys.error(s"not a host:port: $contact"))

  private def node(image: String): GenericContainer[?] =
    val container = new GenericContainer(DockerImageName.parse(image))
    container.withExposedPorts(9042)
    container.withEnv(
      Map(
        "MAX_HEAP_SIZE"  -> "1G",
        "HEAP_NEWSIZE"   -> "256M",
        "JVM_EXTRA_OPTS" ->
          "-Dcassandra.skip_wait_for_gossip_to_settle=0 -Dcassandra.initial_token=0"
      ).asJava
    )
    container.waitingFor(
      Wait.forLogMessage(".*Startup complete.*\\n", 1).withStartupTimeout(Duration.ofMinutes(3))
    )
    container

  private def run(options: CommandLineOptions, contact: SocketAddress[Host]): Unit =
    println(s"seeding ${Schema.Keyspace} on $contact")
    Session.single[IO](contact).use(Schema.create).unsafeRunSync()
    // prepended, as appended arguments would replace those of the @Fork annotation
    val jvmArgs = options.getJvmArgsPrepend.orElse(java.util.List.of[String]()).asScala.toList :+
      s"-D${DriverBench.ContactProperty}=$contact"
    val merged = new OptionsBuilder().parent(options).jvmArgsPrepend(jvmArgs*).build()
    new Runner(merged).run()
    ()
