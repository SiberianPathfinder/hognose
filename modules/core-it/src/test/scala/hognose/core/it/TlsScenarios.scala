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

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import com.comcast.ip4s.*
import com.dimafeng.testcontainers.GenericContainer
import fs2.Stream
import fs2.io.net.Network
import fs2.io.net.tls.TLSContext
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.MountableFile
import hognose.core.{Compression, Connection, ConnectionConfig, TlsConfig, TlsHandshakeFailed}
import hognose.protocol.{Consistency, ProtocolVersion}
import hognose.protocol.it.CassandraSuite
import hognose.protocol.message.{QueryParameters, Request, Response, ResultBody}

import java.time.Duration
import scala.concurrent.duration.*

/** Client-to-node TLS against a real Cassandra.
  *
  * The container gets a copy of `tls/server.p12` from the test resources of `core` (CN=localhost,
  * SAN `IP:127.0.0.1` and `DNS:localhost`) and turns on `client_encryption_options` with it before
  * the image's entrypoint runs, so the native port speaks only TLS. The client trusts it through
  * `tls/truststore.p12`. As the certificate names only this machine, the TLS clients reach the node
  * through a forwarder on 127.0.0.1, which also covers a Docker daemon on another machine.
  *
  * @param image
  *   the Docker image, e.g. `cassandra:5.0`.
  * @param version
  *   the Cassandra version, e.g. `5.0`.
  */
abstract class TlsScenarios(image: String, version: String) extends CassandraSuite(image, version):

  /** Enables encryption in the `client_encryption_options` block (it ends at the first empty line):
    * the keystore line becomes the mounted PKCS12 store with its password, and any other password
    * line goes.
    */
  private val enableTls: String =
    "sed -i '/^client_encryption_options:/,/^$/ { " +
      "s/^  enabled: false/  enabled: true/; " +
      "s#^  keystore: conf/.keystore#  keystore: /etc/cassandra/server.p12\\n" +
      "  keystore_password: changeit\\n  store_type: PKCS12#; " +
      "/^  keystore_password: cassandra/d " +
      "}' /etc/cassandra/cassandra.yaml"

  // Copied rather than bind-mounted, since a remote daemon cannot see this machine's files.
  override val containerDef: GenericContainer.Def[GenericContainer] =
    new GenericContainer.Def(
      GenericContainer(
        dockerImage = image,
        exposedPorts = Seq(9042),
        env = Map(
          "MAX_HEAP_SIZE"  -> "512M",
          "HEAP_NEWSIZE"   -> "128M",
          "JVM_EXTRA_OPTS" ->
            "-Dcassandra.skip_wait_for_gossip_to_settle=0 -Dcassandra.initial_token=0"
        ),
        command = Seq("sh", "-c", s"$enableTls && exec docker-entrypoint.sh cassandra -f"),
        waitStrategy =
          Wait.forLogMessage(".*Startup complete.*\\n", 1).withStartupTimeout(Duration.ofMinutes(3))
      ).configure { container =>
        container.withCopyToContainer(
          MountableFile.forClasspathResource("tls/server.p12", 0x1a4), // 0644
          "/etc/cassandra/server.p12"
        ): Unit
      }
    ) {}

  private val Bound: FiniteDuration = 90.seconds

  private val password = "changeit".toCharArray

  private def context(store: String): IO[TLSContext[IO]] =
    Network[IO].tlsContext.fromKeyStoreResource(s"tls/$store", password, password)

  private val releaseVersion =
    Request.Query("SELECT release_version FROM system.local", QueryParameters(Consistency.One))

  private def config(
      tls: TlsConfig[IO],
      protocolVersion: Option[ProtocolVersion],
      compression: Option[Compression]
  ): ConnectionConfig[IO] =
    ConnectionConfig[IO](
      protocolVersion = protocolVersion,
      compression = compression,
      tls = Some(tls)
    )

  /** The mapped port through [[loopback]], reached by IP or by name. */
  private def reach(byName: Boolean): Resource[IO, SocketAddress[Host]] =
    Resource.eval(address).flatMap(loopback).map { port =>
      if byName then SocketAddress(host"localhost", port)
      else SocketAddress(ip"127.0.0.1", port)
    }

  /** A port on 127.0.0.1 that forwards every connection to `target`, each direction closing its
    * output once the other side's input ends.
    */
  private def loopback(target: SocketAddress[Host]): Resource[IO, Port] =
    for
      server <- Network[IO].bind(SocketAddress(ip"127.0.0.1", Port.Wildcard))
      port   <- Resource.eval(server.address match
        case sa: SocketAddress[Host @unchecked] => IO.pure(sa.port)
        case other => IO.raiseError(new IllegalStateException(s"not bound to an IP: $other")))
      _ <- server.accept
        .map { client =>
          Stream
            .resource(Network[IO].connect(target))
            .flatMap { node =>
              Stream(
                client.reads.through(node.writes) ++ Stream.exec(node.endOfOutput),
                node.reads.through(client.writes) ++ Stream.exec(client.endOfOutput)
              ).parJoinUnbounded
            }
            .handleErrorWith(_ => Stream.empty)
        }
        .parJoinUnbounded
        .compile
        .drain
        .background
    yield port

  for
    protocol    <- List(None, Some(ProtocolVersion.V4))
    compression <- List(None, Some(Compression.lz4))
    byName      <- List(false, true)
  do
    val label = List(
      protocol.fold("negotiated")(v => s"v${v.number}"),
      compression.fold("plain")(_.name),
      if byName then "by name" else "by IP"
    ).mkString(" ")
    test(s"[$version $label] queries run over TLS with hostname verification") {
      (Resource.eval(context("truststore.p12")), reach(byName)).tupled
        .use { (trust, target) =>
          Connection.open[IO](target, config(TlsConfig(trust), protocol, compression)).use { c =>
            c.ask(releaseVersion).map {
              case Response.Result(ResultBody.Rows(_, rows)) =>
                assertEquals(rows.size, 1)
                assertEquals(c.compression, compression)
                protocol.foreach(v => assertEquals(c.version, v))
              case other => fail(s"expected Rows, got $other")
            }
          }
        }
        .timeout(Bound)
    }

  test(s"[$version] a server certificate outside the trust store fails the handshake") {
    (Resource.eval(context("untrusted.p12")), reach(byName = false)).tupled
      .use { (trust, target) =>
        Connection.open[IO](target, config(TlsConfig(trust), None, None)).use_.attempt.map {
          case Left(TlsHandshakeFailed(_, _)) => ()
          case other                          => fail(s"expected TlsHandshakeFailed, got $other")
        }
      }
      .timeout(Bound)
  }

  test(s"[$version] a plaintext connection to the TLS port fails") {
    address
      .flatMap { target =>
        Connection
          .open[IO](target, ConnectionConfig[IO](connectTimeout = 5.seconds))
          .use_
          .attempt
          .map(result => assert(result.isLeft, s"expected a failure, got $result"))
      }
      .timeout(Bound)
  }

class Cassandra41Tls extends TlsScenarios("cassandra:4.1", "4.1")

class Cassandra50Tls extends TlsScenarios("cassandra:5.0", "5.0")
