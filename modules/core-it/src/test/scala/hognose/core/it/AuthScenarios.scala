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

package hognose.core.it

import cats.effect.IO
import com.dimafeng.testcontainers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import hognose.core.{AuthenticationFailed, Authenticator, Connection, ConnectionConfig}
import hognose.protocol.{Consistency, ProtocolVersion}
import hognose.protocol.it.CassandraSuite
import hognose.protocol.message.{QueryParameters, Request, Response, ResultBody}

import java.time.Duration
import scala.concurrent.duration.*

/** Password authentication against one Cassandra version, over v4 and the negotiated version.
  *
  * The container starts with `PasswordAuthenticator` instead of `AllowAllAuthenticator`: the
  * command edits `cassandra.yaml` and then starts the image's own entrypoint. The default superuser
  * `cassandra`/`cassandra` appears some seconds after startup, so the first login retries while it
  * is missing.
  *
  * @param image
  *   the Docker image, e.g. `cassandra:5.0`.
  * @param version
  *   the Cassandra version, e.g. `5.0`.
  */
abstract class AuthScenarios(image: String, version: String) extends CassandraSuite(image, version):

  /** The image's entrypoint is run by `sh`: the edit, then `cassandra -f` through the entrypoint
    * again so that its own setup runs.
    */
  override val containerDef: GenericContainer.Def[GenericContainer] = GenericContainer.Def(
    dockerImage = image,
    exposedPorts = Seq(9042),
    env = Map(
      "MAX_HEAP_SIZE"  -> "512M",
      "HEAP_NEWSIZE"   -> "128M",
      "JVM_EXTRA_OPTS" -> "-Dcassandra.skip_wait_for_gossip_to_settle=0 -Dcassandra.initial_token=0"
    ),
    command = Seq(
      "sh",
      "-c",
      "sed -i 's/^authenticator: AllowAllAuthenticator/authenticator: PasswordAuthenticator/' " +
        "/etc/cassandra/cassandra.yaml && exec docker-entrypoint.sh cassandra -f"
    ),
    waitStrategy = Wait
      .forLogMessage(".*Startup complete.*\\n", 1)
      .withStartupTimeout(
        Duration.ofMinutes(3)
      )
  )

  /** One connection setting that a scenario runs under. */
  private final case class Mode(key: String, protocolVersion: Option[ProtocolVersion])

  private val Bound: FiniteDuration = 90.seconds

  private val Modes: List[Mode] = List(
    Mode("negotiated", None),
    Mode("v4", Some(ProtocolVersion.V4))
  )

  private def bounded[A](io: IO[A]): IO[A] = io.timeout(Bound)

  private def configFor(
      mode: Mode,
      authenticator: Option[Authenticator[IO]]
  ): ConnectionConfig[IO] =
    ConnectionConfig[IO](protocolVersion = mode.protocolVersion, authenticator = authenticator)

  private def plainText(password: String): Option[Authenticator[IO]] =
    Some(Authenticator.plainText[IO]("cassandra", password))

  /** Opens a connection with `config` and runs `use`. */
  private def withConnection[A](config: ConnectionConfig[IO])(
      use: Connection[IO] => IO[A]
  ): IO[A] =
    address.flatMap(a => Connection.open[IO](a, config).use(use))

  /** Like [[withConnection]], but retries an AuthenticationFailed while the superuser is missing,
    * for up to `attempts` tries, two seconds apart.
    */
  private def withLogin[A](config: ConnectionConfig[IO], attempts: Int)(
      use: Connection[IO] => IO[A]
  ): IO[A] =
    withConnection(config)(use).handleErrorWith {
      case _: AuthenticationFailed if attempts > 1 =>
        IO.sleep(2.seconds) *> withLogin(config, attempts - 1)(use)
      case other => IO.raiseError(other)
    }

  private val LoginAttempts: Int = 30

  for mode <- Modes do
    test(s"[$version ${mode.key}] PLAIN login as cassandra queries system.local") {
      bounded(
        withLogin(configFor(mode, plainText("cassandra")), LoginAttempts) { c =>
          c.ask(
            Request.Query(
              "SELECT release_version FROM system.local",
              QueryParameters(Consistency.One)
            )
          ).flatMap {
            case Response.Result(ResultBody.Rows(_, rows)) =>
              IO(assertEquals(rows.size, 1, "system.local rows"))
            case other => IO.raiseError(new AssertionError(s"expected rows, got $other"))
          }
        }
      )
    }

    test(s"[$version ${mode.key}] a wrong password fails with AuthenticationFailed") {
      bounded(
        // the superuser must exist first, or the failure would not be about the password
        withLogin(configFor(mode, plainText("cassandra")), LoginAttempts)(_ => IO.unit) *>
          interceptIO[AuthenticationFailed](
            address.flatMap(a =>
              Connection.open[IO](a, configFor(mode, plainText("not-the-password"))).use_
            )
          ).void
      )
    }

    test(s"[$version ${mode.key}] no authenticator fails with AuthenticationFailed") {
      bounded(
        interceptIO[AuthenticationFailed](
          address.flatMap(a => Connection.open[IO](a, configFor(mode, None)).use_)
        ).void
      )
    }

class Cassandra50AuthScenarios extends AuthScenarios("cassandra:5.0", "5.0")
