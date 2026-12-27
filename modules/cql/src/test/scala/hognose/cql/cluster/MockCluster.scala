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

import cats.effect.{IO, Ref, Resource}
import cats.effect.std.Supervisor
import cats.syntax.all.*
import com.comcast.ip4s.*
import scodec.bits.ByteVector
import hognose.core.testkit.{MockPeer, MockServer, Received}
import hognose.cql.ValueCodec
import hognose.cql.codec.all.*
import hognose.protocol.{ProtocolVersion, Value}
import hognose.protocol.ProtocolVersion.V4
import hognose.protocol.message.*
import hognose.protocol.types.DataType

import java.util.UUID
import scala.concurrent.duration.*

/** One node of a [[MockCluster]], as the cluster describes it in its system tables, the protocol
  * versions it speaks, and whether it has `system.peers_v2` or, as before Cassandra 4.0, only
  * `system.peers`.
  */
final case class MockNodeSpec(
    datacenter: String,
    rack: String,
    tokens: Set[Long],
    versions: List[ProtocolVersion] = List(V4),
    release: String = "4.1.0",
    peersV2: Boolean = true
)

/** A request a node of the cluster got, other than the ones the cluster answers itself. */
final case class Seen(node: Int, connection: Int, request: Request)

/** Several [[MockServer]]s that act as the nodes of one cluster (protocol v4 unless its spec says
  * otherwise).
  *
  * Each node has its own schema version in `system.local` ([[localSchemas]]) and the one the other
  * nodes list for it in `system.peers_v2` ([[gossipedSchemas]]), which lag behind in a real
  * cluster.
  *
  * Every connection is served the same way: the handshake, then each request in its own fiber. The
  * cluster answers by itself REGISTER (READY), `SELECT * FROM system.local`, `SELECT * FROM
  * system.peers_v2`, `SELECT keyspace_name, replication FROM system_schema.keyspaces` and `USE
  * "<ks>"` (SetKeyspace); everything else is logged as [[Seen]] and answered by the test's
  * `handler`, which may also never answer.
  *
  * Node `i` advertises `10.0.0.<i+1>:9042`; [[translator]] maps those addresses to the servers.
  * [[hostAt]] says which host id each server has, and which servers the peers table lists. The next
  * [[failingPeers]] reads of the peers table fail with an ERROR; each takes [[slowPeers]].
  */
final class MockCluster private (
    val servers: Vector[MockServer],
    specs: Vector[MockNodeSpec],
    val hostIds: Vector[UUID],
    val localSchemas: Vector[Ref[IO, UUID]],
    val gossipedSchemas: Vector[Ref[IO, UUID]],
    private[cluster] val seenRef: Ref[IO, Vector[Seen]],
    private[cluster] val systemRef: Ref[IO, Vector[(Int, String)]],
    val peers: Ref[IO, Vector[(Int, MockPeer)]],
    val hostAt: Ref[IO, Vector[Option[Int]]],
    val failingPeers: Ref[IO, Int],
    val slowPeers: Ref[IO, FiniteDuration]
):
  private[cluster] def spec(node: Int): MockNodeSpec = specs(node)

  def advertised(node: Int): SocketAddress[IpAddress] =
    SocketAddress(IpAddress.fromString(s"10.0.0.${node + 1}").getOrElse(ip"10.0.0.1"), port"9042")

  val translator: AddressTranslator =
    AddressTranslator.fromMap(servers.indices.map(i => advertised(i) -> servers(i).address).toMap)

  /** Node `node` has schema version `version`, and the other nodes know it. */
  def setSchema(node: Int, version: UUID): IO[Unit] =
    localSchemas(node).set(version) *> gossipedSchemas(node).set(version)

  /** The requests the handler got, in arrival order. */
  def requests: IO[Vector[Seen]] = seenRef.get

  /** The system queries each node got, `(node, sql)`, in arrival order. */
  def systemLog: IO[Vector[(Int, String)]] = systemRef.get

object MockCluster:

  /** Starts a server per spec. `handler(node, received)` answers the requests the cluster does not
    * answer itself; `None` leaves the request unanswered. `keyspaces` are the replication options
    * of `system_schema.keyspaces`.
    */
  def resource(
      specs: List[MockNodeSpec],
      keyspaces: Map[String, Map[String, String]] = Map.empty
  )(handler: (Int, Received) => IO[Option[Response]]): Resource[IO, MockCluster] =
    for
      servers     <- specs.traverse(_ => MockServer.resource)
      supervisor  <- Supervisor[IO]
      locals      <- Resource.eval(specs.traverse(_ => Ref[IO].of(SchemaA)))
      gossiped    <- Resource.eval(specs.traverse(_ => Ref[IO].of(SchemaA)))
      seen        <- Resource.eval(Ref[IO].of(Vector.empty[Seen]))
      system      <- Resource.eval(Ref[IO].of(Vector.empty[(Int, String)]))
      peers       <- Resource.eval(Ref[IO].of(Vector.empty[(Int, MockPeer)]))
      connections <- Resource.eval(Ref[IO].of(0))
      hostAt      <- Resource.eval(Ref[IO].of(specs.indices.map(Option(_)).toVector))
      failing     <- Resource.eval(Ref[IO].of(0))
      slow        <- Resource.eval(Ref[IO].of(Duration.Zero))
      ids = specs.indices
        .map(i => UUID.fromString(f"00000000-0000-0000-0000-${i + 1}%012d"))
        .toVector
      cluster = new MockCluster(
        servers.toVector,
        specs.toVector,
        ids,
        locals.toVector,
        gossiped.toVector,
        seen,
        system,
        peers,
        hostAt,
        failing,
        slow
      )
      _ <- servers.zipWithIndex.traverse_ { (server, node) =>
        accept(cluster, server, node, connections, keyspaces, handler, supervisor).background
      }
    yield cluster

  val SchemaA: UUID = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
  val SchemaB: UUID = UUID.fromString("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")

  /** Serves every connection to `server`, forever. */
  private def accept(
      cluster: MockCluster,
      server: MockServer,
      node: Int,
      connections: Ref[IO, Int],
      keyspaces: Map[String, Map[String, String]],
      handler: (Int, Received) => IO[Option[Response]],
      supervisor: Supervisor[IO]
  ): IO[Unit] =
    server
      .nextPeer(1.hour)
      .flatMap { peer =>
        connections.getAndUpdate(_ + 1).flatMap { connection =>
          cluster.peers.update(_ :+ (node -> peer)) *>
            supervisor.supervise(
              serve(cluster, peer, node, connection, keyspaces, handler, supervisor)
            )
        }
      }
      .foreverM

  private def serve(
      cluster: MockCluster,
      peer: MockPeer,
      node: Int,
      connection: Int,
      keyspaces: Map[String, Map[String, String]],
      handler: (Int, Received) => IO[Option[Response]],
      supervisor: Supervisor[IO]
  ): IO[Unit] =
    val loop = peer.nextRequest(1.hour).flatMap { received =>
      val answer = system(cluster, node, keyspaces, received).flatMap {
        case Some(response) => IO.pure(Some(response))
        case None           =>
          cluster.seenBy(node, connection, received.request) *> handler(node, received)
      }
      supervisor.supervise(answer.flatMap(_.traverse_(peer.respond(received, _)))).void
    }
    (peer.handshake(cluster.spec(node).versions) *> loop.foreverM).attempt.void

  /** The answer the cluster gives by itself, if any. */
  private def system(
      cluster: MockCluster,
      node: Int,
      keyspaces: Map[String, Map[String, String]],
      received: Received
  ): IO[Option[Response]] =
    received.request match
      case Request.Register(_)                                  => IO.pure(Some(Response.Ready))
      case Request.Query(sql @ "SELECT * FROM system.local", _) =>
        cluster.logSystem(node, sql) *> cluster.localRow(node).map(row => Some(rows(List(row))))
      case Request.Query("SELECT * FROM system.peers_v2", _) if !cluster.spec(node).peersV2 =>
        IO.pure(Some(Response.Error(ErrorBody(ErrorKind.Invalid, "unconfigured table"))))
      case Request.Query(
            sql @ ("SELECT * FROM system.peers_v2" | "SELECT * FROM system.peers"),
            _
          ) =>
        val listed = cluster.hostAt.get.flatMap { hosts =>
          cluster.servers.indices
            .filter(server => server != node && hosts(server).isDefined)
            .toList
            .traverse(server => cluster.peerRow(server, hosts(server).get))
            .map(rows)
        }
        val failed = Response.Error(ErrorBody(ErrorKind.ServerError, "mock error"))
        cluster.logSystem(node, sql) *> cluster.slowPeers.get.flatMap(IO.sleep) *>
          cluster.failingPeers
            .modify(n => ((n - 1).max(0), n > 0))
            .ifM(IO.pure(failed), listed)
            .map(Some(_))
      case Request.Query(
            sql @ "SELECT keyspace_name, replication FROM system_schema.keyspaces",
            _
          ) =>
        cluster
          .logSystem(node, sql)
          .as(Some(rows(keyspaces.toList.map { (name, options) =>
            List(
              "keyspace_name" -> cell(text, name),
              "replication"   -> cell(map(text, text), options)
            )
          })))
      case Request.Query(use, _) if use.startsWith("USE \"") =>
        cluster
          .seenBy(node, -1, received.request)
          .as(
            Some(Response.Result(ResultBody.SetKeyspace(use.drop(5).dropRight(1))))
          )
      case _ => IO.pure(None)

  private[cluster] def cell[A](codec: ValueCodec[A], a: A): Option[ByteVector] =
    codec.encodeValue(a) match
      case Right(Value.Present(bytes)) => Some(bytes)
      case _                           => None

  private val types: Map[String, DataType] = Map(
    "host_id"         -> DataType.Uuid,
    "data_center"     -> DataType.Varchar,
    "rack"            -> DataType.Varchar,
    "tokens"          -> DataType.Set(DataType.Varchar),
    "rpc_address"     -> DataType.Inet,
    "rpc_port"        -> DataType.Int,
    "schema_version"  -> DataType.Uuid,
    "partitioner"     -> DataType.Varchar,
    "peer"            -> DataType.Inet,
    "native_address"  -> DataType.Inet,
    "native_port"     -> DataType.Int,
    "release_version" -> DataType.Varchar,
    "keyspace_name"   -> DataType.Varchar,
    "replication"     -> DataType.Map(DataType.Varchar, DataType.Varchar)
  )

  /** A Rows result with the columns of the first row, in that order. */
  private def rows(table: List[List[(String, Option[ByteVector])]]): Response =
    val names   = table.headOption.map(_.map(_._1)).getOrElse(List("host_id"))
    val columns = names.map(name => ColumnSpec("system", "t", name, types(name)))
    Response.Result(
      ResultBody.Rows(
        RowsMetadata(columns.size, None, Some(columns)),
        table.map(_.map(_._2).toVector).toVector
      )
    )

  extension (cluster: MockCluster)
    private def seenBy(node: Int, connection: Int, request: Request): IO[Unit] =
      cluster.seenRef.update(_ :+ Seen(node, connection, request))

    private def logSystem(node: Int, sql: String): IO[Unit] =
      cluster.systemRef.update(_ :+ (node -> sql))

    private def localRow(node: Int): IO[List[(String, Option[ByteVector])]] =
      (cluster.localSchemas(node).get, cluster.hostAt.get).mapN { (version, hosts) =>
        val spec = cluster.spec(node)
        List(
          "host_id"        -> cell(uuid, cluster.hostIds(hosts(node).getOrElse(node))),
          "data_center"    -> cell(text, spec.datacenter),
          "rack"           -> cell(text, spec.rack),
          "tokens"         -> cell(set(text), spec.tokens.map(_.toString)),
          "rpc_address"    -> cell(inet, cluster.advertised(node).host),
          "rpc_port"       -> cell(int, 9042),
          "schema_version" -> cell(uuid, version),
          "partitioner"    -> cell(text, "org.apache.cassandra.dht.Murmur3Partitioner")
        )
      }

    /** The peers row of server `node`, which has the host id of node `host`. */
    private def peerRow(node: Int, host: Int): IO[List[(String, Option[ByteVector])]] =
      cluster.gossipedSchemas(node).get.map { version =>
        val spec = cluster.spec(node)
        List(
          "peer"            -> cell(inet, cluster.advertised(node).host),
          "host_id"         -> cell(uuid, cluster.hostIds(host)),
          "data_center"     -> cell(text, spec.datacenter),
          "rack"            -> cell(text, spec.rack),
          "tokens"          -> cell(set(text), spec.tokens.map(_.toString)),
          "native_address"  -> cell(inet, cluster.advertised(node).host),
          "native_port"     -> cell(int, 9042),
          "rpc_address"     -> cell(inet, cluster.advertised(node).host),
          "release_version" -> cell(text, spec.release),
          "schema_version"  -> cell(uuid, version)
        )
      }
