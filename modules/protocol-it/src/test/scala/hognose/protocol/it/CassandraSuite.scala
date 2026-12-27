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

package hognose.protocol.it

import cats.effect.{IO, Resource}
import com.comcast.ip4s.{Host, Port, SocketAddress}
import com.dimafeng.testcontainers.GenericContainer
import com.dimafeng.testcontainers.munit.TestContainerForAll
import munit.CatsEffectSuite
import org.testcontainers.containers.wait.strategy.Wait
import hognose.protocol.ProtocolVersion

import java.time.Duration

/** Starts one Cassandra container per suite and hands out raw connections to it.
  *
  * @param image
  *   the Docker image, e.g. `cassandra:4.1`.
  * @param version
  *   a short label for fixture folders and test names, e.g. `4.1`.
  */
abstract class CassandraSuite(image: String, val version: String)
    extends CatsEffectSuite
    with TestContainerForAll:

  override val munitIOTimeout = scala.concurrent.duration.Duration(2, "min")

  override val containerDef: GenericContainer.Def[GenericContainer] = GenericContainer.Def(
    dockerImage = image,
    exposedPorts = Seq(9042),
    env = Map(
      "MAX_HEAP_SIZE"  -> "512M",
      "HEAP_NEWSIZE"   -> "128M",
      "JVM_EXTRA_OPTS" -> "-Dcassandra.skip_wait_for_gossip_to_settle=0 -Dcassandra.initial_token=0"
    ),
    waitStrategy =
      Wait.forLogMessage(".*Startup complete.*\\n", 1).withStartupTimeout(Duration.ofMinutes(3))
  )

  /** The CQL native port of the running container. */
  def address: IO[SocketAddress[Host]] = IO {
    withContainers { container =>
      (Host.fromString(container.host), Port.fromInt(container.mappedPort(9042)))
    }
  }.flatMap {
    case (Some(host), Some(port)) => IO.pure(SocketAddress(host, port))
    case other => IO.raiseError(new IllegalStateException(s"bad container address $other"))
  }

  /** A connection that has already completed STARTUP with `protocol`. */
  def connection(protocol: ProtocolVersion): Resource[IO, RawConnection] =
    Resource.eval(address).flatMap(RawConnection.ready(_, protocol))

  /** A connection with no handshake yet, that will send `protocol` envelopes. */
  def rawConnection(protocol: ProtocolVersion): Resource[IO, RawConnection] =
    Resource.eval(address).flatMap(RawConnection.connect(_, protocol))
