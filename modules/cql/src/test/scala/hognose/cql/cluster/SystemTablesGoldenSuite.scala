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

import cats.effect.IO
import cats.syntax.all.*
import com.comcast.ip4s.*
import scodec.bits.*
import hognose.core.{CassandraError, Connection, ConnectionConfig}
import hognose.core.testkit.{MockPeer, MockServer, Received}
import hognose.cql.ValueCodec
import hognose.cql.codec.all.*
import hognose.cql.cluster.SystemTables.{Local, PeersTable}
import hognose.protocol.{Consistency, Value}
import hognose.protocol.ProtocolVersion.V4
import hognose.protocol.message.*
import hognose.protocol.types.DataType

import java.util.UUID
import scala.concurrent.duration.*

/** How the system tables are read: which columns count, what is a usable peer, and the queries the
  * control connection sends, against a scripted [[MockServer]].
  */
class SystemTablesGoldenSuite extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 60.seconds

  private def cell[A](codec: ValueCodec[A], a: A): Option[ByteVector] =
    codec.encodeValue(a) match
      case Right(Value.Present(bytes)) => Some(bytes)
      case other                       => fail(s"cannot encode $a: $other")

  private val hostA       = UUID.fromString("11111111-1111-1111-1111-111111111111")
  private val hostB       = UUID.fromString("22222222-2222-2222-2222-222222222222")
  private val hostC       = UUID.fromString("33333333-3333-3333-3333-333333333333")
  private val schema      = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
  private val partitioner = "org.apache.cassandra.dht.Murmur3Partitioner"
  private val connected   = SocketAddress(ip"127.0.0.1", port"19042")

  /** A system.local row of Cassandra 4.0+, plus a column the reader does not use. */
  private val fullLocal: Map[String, Option[ByteVector]] = Map(
    "key"             -> cell(text, "local"),
    "host_id"         -> cell(uuid, hostA),
    "data_center"     -> cell(text, "dc1"),
    "rack"            -> cell(text, "r1"),
    "tokens"          -> cell(set(text), Set("-5", "10", "not-a-token")),
    "rpc_address"     -> cell(inet, ip"10.0.0.1"),
    "rpc_port"        -> cell(int, 9043),
    "release_version" -> cell(text, "5.0.9"),
    "schema_version"  -> cell(uuid, schema),
    "partitioner"     -> cell(text, partitioner),
    "cluster_name"    -> cell(text, "Test Cluster")
  )

  test("a full system.local row"):
    assertEquals(
      SystemTables.parseLocal(SystemRow(fullLocal), connected),
      Right(
        Local(
          NodeInfo(
            hostA,
            SocketAddress(ip"10.0.0.1", port"9043"),
            "dc1",
            "r1",
            Set(Token(-5), Token(10)),
            Some("5.0.9"),
            Some(schema)
          ),
          Some(partitioner)
        )
      )
    )

  test("system.local without rpc_port, with a wildcard rpc_address and no optional columns"):
    val row = Map(
      "host_id"     -> cell(uuid, hostA),
      "data_center" -> cell(text, "dc1"),
      "rack"        -> cell(text, "r1"),
      "rpc_address" -> cell(inet, ip"0.0.0.0")
    )
    assertEquals(
      SystemTables.parseLocal(SystemRow(row), connected),
      Right(Local(NodeInfo(hostA, connected, "dc1", "r1", Set.empty, None, None), None))
    )

  test("system.local with a null rpc_address keeps rpc_port"):
    val row = fullLocal ++ Map("rpc_address" -> None, "tokens" -> None)
    assertEquals(
      SystemTables.parseLocal(SystemRow(row), connected).map(_.node.rpcAddress),
      Right(SocketAddress(ip"127.0.0.1", port"9043"))
    )

  test("system.local without a required column, or with a cell that does not decode"):
    assertEquals(
      SystemTables.parseLocal(SystemRow(fullLocal - "host_id"), connected),
      Left("host_id is missing")
    )
    assertEquals(
      SystemTables.parseLocal(SystemRow(fullLocal.updated("data_center", None)), connected),
      Left("data_center is missing")
    )
    assertEquals(
      SystemTables.parseLocal(SystemRow(fullLocal - "rack"), connected),
      Left("rack is missing")
    )
    val broken =
      SystemTables.parseLocal(SystemRow(fullLocal.updated("host_id", Some(hex"0102"))), connected)
    assert(broken.left.exists(_.startsWith("host_id: ")), broken)

  test("SystemRow.get and required"):
    val row = SystemRow(Map("a" -> cell(int, 7), "n" -> None, "bad" -> Some(hex"01")))
    assertEquals(row.get("a", int), Right(Some(7)))
    assertEquals(row.get("n", int), Right(None))
    assertEquals(row.get("absent", int), Right(None))
    assert(row.get("bad", int).left.exists(_.startsWith("bad: ")))
    assertEquals(row.required("a", int), Right(7))
    assertEquals(row.required("n", int), Left("n is missing"))
    assertEquals(row.required("absent", int), Left("absent is missing"))

  private val peerV2: Map[String, Option[ByteVector]] = Map(
    "peer"            -> cell(inet, ip"10.0.0.12"),
    "peer_port"       -> cell(int, 7000),
    "host_id"         -> cell(uuid, hostB),
    "data_center"     -> cell(text, "dc2"),
    "rack"            -> cell(text, "r2"),
    "tokens"          -> cell(set(text), Set("100")),
    "native_address"  -> cell(inet, ip"10.0.0.2"),
    "native_port"     -> cell(int, 9042),
    "release_version" -> cell(text, "4.1.5"),
    "schema_version"  -> cell(uuid, schema),
    "preferred_ip"    -> None
  )

  private val nodeB = NodeInfo(
    hostB,
    SocketAddress(ip"10.0.0.2", port"9042"),
    "dc2",
    "r2",
    Set(Token(100)),
    Some("4.1.5"),
    Some(schema)
  )

  test("a system.peers_v2 row uses native_address and native_port"):
    assertEquals(SystemTables.parsePeer(PeersTable.V2, SystemRow(peerV2), port"1"), Some(nodeB))

  test("a wildcard native_address is replaced by peer"):
    val row = peerV2.updated("native_address", cell(inet, ip"::"))
    assertEquals(
      SystemTables.parsePeer(PeersTable.V2, SystemRow(row), port"1").map(_.rpcAddress),
      Some(SocketAddress(ip"10.0.0.12", port"9042"))
    )

  test("peers without host_id, data_center, rack, tokens or an address are skipped"):
    List("host_id", "data_center", "rack", "tokens", "native_address", "native_port").foreach {
      column =>
        assertEquals(
          SystemTables.parsePeer(PeersTable.V2, SystemRow(peerV2.updated(column, None)), port"1"),
          None,
          column
        )
    }
    assertEquals(
      SystemTables
        .parsePeer(PeersTable.V2, SystemRow(peerV2.updated("rack", Some(hex"ff"))), port"1"),
      None
    )

  private val peerV1: Map[String, Option[ByteVector]] = Map(
    "peer"            -> cell(inet, ip"10.0.0.13"),
    "host_id"         -> cell(uuid, hostC),
    "data_center"     -> cell(text, "dc1"),
    "rack"            -> cell(text, "r1"),
    "tokens"          -> cell(set(text), Set("200", "300")),
    "rpc_address"     -> cell(inet, ip"10.0.0.3"),
    "release_version" -> cell(text, "3.11.17")
  )

  test("a system.peers row uses rpc_address at the given port, or peer for a wildcard"):
    assertEquals(
      SystemTables.parsePeer(PeersTable.V1, SystemRow(peerV1), port"9050"),
      Some(
        NodeInfo(
          hostC,
          SocketAddress(ip"10.0.0.3", port"9050"),
          "dc1",
          "r1",
          Set(Token(200), Token(300)),
          Some("3.11.17"),
          None
        )
      )
    )
    val wildcard = peerV1.updated("rpc_address", cell(inet, ip"0.0.0.0"))
    assertEquals(
      SystemTables.parsePeer(PeersTable.V1, SystemRow(wildcard), port"9050").map(_.rpcAddress),
      Some(SocketAddress(ip"10.0.0.13", port"9050"))
    )
    assertEquals(SystemTables.parsePeer(PeersTable.V1, SystemRow(peerV2), port"9050"), None)
    assertEquals(SystemTables.parsePeer(PeersTable.V2, SystemRow(peerV1), port"9050"), None)

  // Over a connection

  /** Runs the scripted server next to a connection; both sides must finish. */
  private def withConnection[A](
      server: MockPeer => IO[Unit]
  )(client: Connection[IO] => IO[A]): IO[A] =
    MockServer.resource
      .use { srv =>
        val config = ConnectionConfig[IO](
          protocolVersion = Some(V4),
          connectTimeout = 2.seconds,
          requestTimeout = 2.seconds,
          heartbeatInterval = None
        )
        val serverSide = srv.nextPeer().flatMap(peer => peer.handshake(List(V4)) *> server(peer))
        val clientSide = Connection.open[IO](srv.address, config).use(client)
        (serverSide, clientSide).parTupled.map(_._2)
      }
      .timeout(30.seconds)

  /** Reads the next request, checks it is `QUERY <sql>` at ONE without paging, and returns it. */
  private def expectQuery(peer: MockPeer, sql: String): IO[Received] =
    peer.nextRequest().map { received =>
      received.request match
        case Request.Query(query, params) =>
          assertEquals(query, sql)
          assertEquals(params.consistency, Consistency.One)
          assertEquals(params.pageSize, None)
          assertEquals(params.values, QueryValues.empty)
        case other => fail(s"expected QUERY $sql, got $other")
      received
    }

  private val types: Map[String, DataType] = Map(
    "key"             -> DataType.Varchar,
    "host_id"         -> DataType.Uuid,
    "data_center"     -> DataType.Varchar,
    "rack"            -> DataType.Varchar,
    "tokens"          -> DataType.Set(DataType.Varchar),
    "rpc_address"     -> DataType.Inet,
    "rpc_port"        -> DataType.Int,
    "release_version" -> DataType.Varchar,
    "schema_version"  -> DataType.Uuid,
    "partitioner"     -> DataType.Varchar,
    "cluster_name"    -> DataType.Varchar,
    "peer"            -> DataType.Inet,
    "peer_port"       -> DataType.Int,
    "native_address"  -> DataType.Inet,
    "native_port"     -> DataType.Int,
    "preferred_ip"    -> DataType.Inet,
    "keyspace_name"   -> DataType.Varchar,
    "replication"     -> DataType.Map(DataType.Varchar, DataType.Varchar)
  )

  /** A Rows result of `table` with the columns of the first row, in that order. */
  private def rows(table: String, maps: List[Map[String, Option[ByteVector]]]): Response =
    val names   = maps.headOption.map(_.keys.toList.sorted).getOrElse(List("key"))
    val columns = names.map(name => ColumnSpec("system", table, name, types(name)))
    Response.Result(
      ResultBody.Rows(
        RowsMetadata(columns.size, None, Some(columns)),
        maps.map(m => names.map(m.getOrElse(_, None)).toVector).toVector
      )
    )

  test("local reads SELECT * FROM system.local, falling back to the connection's address"):
    val row = fullLocal - "rpc_address" - "rpc_port"
    withConnection { peer =>
      expectQuery(peer, "SELECT * FROM system.local").flatMap(r =>
        peer.respond(r, rows("local", List(row)))
      )
    } { connection =>
      SystemTables.local(connection).map { local =>
        assertEquals(local.node.rpcAddress, connection.remote)
        assertEquals(local.node.hostId, hostA)
        assertEquals(local.partitioner, Some(partitioner))
      }
    }

  test("local without rows, or with another result, is a malformed table"):
    withConnection { peer =>
      expectQuery(peer, "SELECT * FROM system.local").flatMap(r =>
        peer.respond(r, rows("local", Nil))
      ) *>
        expectQuery(peer, "SELECT * FROM system.local").flatMap(r =>
          peer.respond(r, Response.Result(ResultBody.Void))
        ) *>
        expectQuery(peer, "SELECT * FROM system.local").flatMap(r =>
          peer.respond(r, rows("local", List(fullLocal - "rack")))
        )
    } { connection =>
      for
        empty  <- SystemTables.local(connection).attempt
        void   <- SystemTables.local(connection).attempt
        noRack <- SystemTables.local(connection).attempt
      yield
        assertEquals(empty, Left(MalformedSystemTable("system.local", "no row")))
        assertEquals(void, Left(MalformedSystemTable("system.local", "expected Rows, got Void")))
        assertEquals(noRack, Left(MalformedSystemTable("system.local", "rack is missing")))
        assertEquals(
          MalformedSystemTable("system.local", "no row").getMessage,
          "system.local: no row"
        )
    }

  test("peers tries system.peers_v2, falls back to system.peers on Invalid, skips unusable rows"):
    val unusable = peerV1 - "tokens"
    withConnection { peer =>
      expectQuery(peer, "SELECT * FROM system.peers_v2").flatMap(r =>
        peer.respond(
          r,
          Response.Error(ErrorBody(ErrorKind.Invalid, "unconfigured table peers_v2"))
        )
      ) *>
        expectQuery(peer, "SELECT * FROM system.peers").flatMap(r =>
          peer.respond(r, rows("peers", List(peerV1, unusable)))
        ) *>
        expectQuery(peer, "SELECT * FROM system.peers").flatMap(r =>
          peer.respond(r, rows("peers", Nil))
        )
    } { connection =>
      for
        first  <- SystemTables.peers(connection, None)
        second <- SystemTables.peers(connection, Some(PeersTable.V1))
      yield
        assertEquals(first._1, PeersTable.V1)
        assertEquals(
          first._2.map(_.rpcAddress),
          List(SocketAddress(ip"10.0.0.3", connection.remote.port))
        )
        assertEquals(second, (PeersTable.V1, Nil))
    }

  test("peers reads system.peers_v2 when it exists and does not hide other errors"):
    withConnection { peer =>
      expectQuery(peer, "SELECT * FROM system.peers_v2").flatMap(r =>
        peer.respond(r, rows("peers_v2", List(peerV2)))
      ) *>
        expectQuery(peer, "SELECT * FROM system.peers_v2").flatMap(r =>
          peer.respond(r, Response.Error(ErrorBody(ErrorKind.Unauthorized, "no")))
        )
    } { connection =>
      for
        found  <- SystemTables.peers(connection, None)
        denied <- SystemTables.peers(connection, Some(PeersTable.V2)).attempt
      yield
        assertEquals(found, (PeersTable.V2, List(nodeB)))
        assert(
          denied.left.exists {
            case error: CassandraError => error.kind == ErrorKind.Unauthorized
            case _                     => false
          },
          denied
        )
    }

  test("keyspaces reads the replication of every keyspace"):
    val local        = "org.apache.cassandra.locator.LocalStrategy"
    val simple       = "org.apache.cassandra.locator.SimpleStrategy"
    val keyspaceRows = List(
      Map(
        "keyspace_name" -> cell(text, "system"),
        "replication"   -> cell(map(text, text), Map("class" -> local))
      ),
      Map(
        "keyspace_name" -> cell(text, "shop"),
        "replication"   -> cell(
          map(text, text),
          Map("class" -> simple, "replication_factor" -> "3")
        )
      )
    )
    withConnection { peer =>
      expectQuery(peer, "SELECT keyspace_name, replication FROM system_schema.keyspaces")
        .flatMap(r => peer.respond(r, rows("keyspaces", keyspaceRows)))
    } { connection =>
      SystemTables.keyspaces(connection).map { keyspaces =>
        assertEquals(
          keyspaces,
          Map("system" -> Replication.Other(local), "shop" -> Replication.Simple(3))
        )
      }
    }
