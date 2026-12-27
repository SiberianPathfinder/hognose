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

import cats.effect.Temporal
import cats.syntax.all.*
import com.comcast.ip4s.*
import scodec.bits.ByteVector
import hognose.core.{CassandraError, Connection}
import hognose.cql.{resultName, ValueCodec}
import hognose.cql.codec.all.*
import hognose.protocol.Consistency
import hognose.protocol.message.{
  ErrorKind,
  QueryParameters,
  Request,
  Response,
  ResultBody,
  RowsMetadata
}

/** One row of a system table, by column name: system tables differ between Cassandra versions and
  * ScyllaDB, so they are read with `SELECT *` and only the columns that exist are used.
  */
private[cql] final case class SystemRow(cells: Map[String, Option[ByteVector]]):

  /** Column `name` decoded with `codec`: `Right(None)` when the row has no such column or it is
    * null, `Left("<name>: <decoding error>")` when the cell does not decode.
    */
  def get[A](name: String, codec: ValueCodec[A]): Either[String, Option[A]] =
    cells.get(name).flatten match
      case None        => Right(None)
      case Some(bytes) =>
        codec.decodeValue(Some(bytes)).left.map(reason => s"$name: $reason").map(Some(_))

  /** Like [[get]], but a missing or null column is `Left("<name> is missing")`. */
  def required[A](name: String, codec: ValueCodec[A]): Either[String, A] =
    get(name, codec).flatMap {
      case Some(a) => Right(a)
      case None    => Left(s"$name is missing")
    }

object SystemRow:
  /** The rows of a Rows result, each cell under its column's name. `Left` when the result has no
    * column metadata, which a QUERY without `skip_metadata` always has.
    */
  def all(
      metadata: RowsMetadata,
      rows: Vector[Vector[Option[ByteVector]]]
  ): Either[String, List[SystemRow]] =
    metadata.columns match
      case None          => Left("no column metadata")
      case Some(columns) =>
        val names = columns.map(_.name)
        rows.toList.traverse { cells =>
          if cells.size == names.size then Right(SystemRow(names.zip(cells).toMap))
          else Left(s"a row has ${cells.size} cells, expected ${names.size}")
        }

/** Reads the cluster's nodes and keyspaces from the system tables over one connection, the control
  * connection. Every query is a QUERY with consistency `ONE` and no paging. A server ERROR raises
  * [[hognose.core.CassandraError]] (except as described for [[peers]]); a result that is not Rows,
  * or rows that do not parse, raise [[MalformedSystemTable]].
  */
private[cql] object SystemTables:

  /** Where the other nodes are listed: `system.peers_v2` since Cassandra 4.0, `system.peers` in
    * Cassandra 3.x and ScyllaDB.
    */
  enum PeersTable(val name: String):
    case V2 extends PeersTable("system.peers_v2")
    case V1 extends PeersTable("system.peers")

  /** The node the connection is to, and the cluster's partitioner (`partitioner`, e.g.
    * `org.apache.cassandra.dht.Murmur3Partitioner`).
    */
  final case class Local(node: NodeInfo, partitioner: Option[String])

  /** `SELECT * FROM system.local`, parsed with [[parseLocal]]; the connection's remote address is
    * the fallback address. [[MalformedSystemTable]] reasons: `"expected Rows, got <result>"`
    * (`Void`, `SetKeyspace`, ... as [[hognose.cql.UnexpectedResult]] names them), `"no column
    * metadata"`, `"no row"`, or the `Left` of [[parseLocal]].
    */
  def local[F[_]: Temporal](connection: Connection[F]): F[Local] =
    rowsOf(connection, "system.local", "SELECT * FROM system.local").flatMap {
      case Nil      => malformed[F, Local]("system.local", "no row")
      case row :: _ =>
        parseLocal(row, connection.remote).fold(
          reason => malformed[F, Local]("system.local", reason),
          found => Temporal[F].pure(found)
        )
    }

  /** `SELECT * FROM <table>` for `table`, or when it is `None`, `system.peers_v2` first and
    * `system.peers` when the server rejects that with ERROR Invalid (unknown table). Returns the
    * table that answered, for the next call, and the rows that [[parsePeer]] accepts, with the
    * connection's port as the native port of `system.peers`.
    */
  def peers[F[_]: Temporal](
      connection: Connection[F],
      table: Option[PeersTable]
  ): F[(PeersTable, List[NodeInfo])] =
    table match
      case Some(chosen) => peersOf(connection, chosen).map(nodes => (chosen, nodes))
      case None         =>
        Temporal[F].attempt(peersOf(connection, PeersTable.V2)).flatMap {
          case Right(nodes) =>
            Temporal[F].pure[(PeersTable, List[NodeInfo])]((PeersTable.V2, nodes))
          case Left(error: CassandraError) if error.kind == ErrorKind.Invalid =>
            peersOf(connection, PeersTable.V1).map(nodes => (PeersTable.V1: PeersTable, nodes))
          case Left(error) => Temporal[F].raiseError(error)
        }

  /** `SELECT keyspace_name, replication FROM system_schema.keyspaces`: every keyspace's
    * [[Replication]] (`replication` is a map<text, text>, read with [[Replication.parse]]). Both
    * columns are required; a row without them raises [[MalformedSystemTable]] with the reason of
    * [[SystemRow.required]].
    */
  def keyspaces[F[_]: Temporal](connection: Connection[F]): F[Map[String, Replication]] =
    val table = "system_schema.keyspaces"
    rowsOf(connection, table, s"SELECT keyspace_name, replication FROM $table").flatMap { rows =>
      rows
        .traverse(keyspaceOf)
        .fold(
          reason => malformed[F, Map[String, Replication]](table, reason),
          entries => Temporal[F].pure(entries.toMap)
        )
    }

  /** A `system.local` row. `host_id` (uuid), `data_center` (text) and `rack` (text) are required.
    * The node's address is `rpc_address` (inet) at `rpc_port` (int, Cassandra 4.0+); either one,
    * when missing, null or (for the address) a wildcard `0.0.0.0` / `::`, is taken from
    * `connected`. `tokens` (set<text>) is optional, entries are read with [[Token.parse]];
    * `release_version` (text), `schema_version` (uuid) and `partitioner` (text) are optional.
    * `Left` names the first required column that is missing or any column that does not decode.
    */
  def parseLocal(row: SystemRow, connected: SocketAddress[IpAddress]): Either[String, Local] =
    for
      hostId         <- row.required("host_id", uuid)
      datacenter     <- row.required("data_center", text)
      rack           <- row.required("rack", text)
      tokens         <- row.get("tokens", set(text))
      rpcAddress     <- row.get("rpc_address", inet)
      rpcPort        <- row.get("rpc_port", portCodec)
      releaseVersion <- row.get("release_version", text)
      schemaVersion  <- row.get("schema_version", uuid)
      partitioner    <- row.get("partitioner", text)
    yield Local(
      NodeInfo(
        hostId,
        SocketAddress(
          rpcAddress.filterNot(isWildcard).getOrElse(connected.host),
          rpcPort.getOrElse(connected.port)
        ),
        datacenter,
        rack,
        parseTokens(tokens.getOrElse(Set.empty)),
        releaseVersion,
        schemaVersion
      ),
      partitioner
    )

  /** A row of `system.peers_v2` or `system.peers`, or `None` when it does not describe a usable
    * node (like the DataStax driver, which skips such rows as left over from removed nodes): one of
    * `host_id`, `data_center`, `rack`, `tokens` or the address is missing or null, or a column does
    * not decode.
    *   - `system.peers_v2`: the address is `native_address` (inet) at `native_port` (int).
    *   - `system.peers`: the address is `rpc_address` (inet) at `port`.
    *   - A wildcard address is replaced by `peer` (inet), the node's broadcast address.
    *
    * Tokens, `release_version` and `schema_version` are read as in [[parseLocal]].
    */
  def parsePeer(table: PeersTable, row: SystemRow, port: Port): Option[NodeInfo] =
    peerOf(table, row, port).toOption

  /** The table's own address column (see [[parsePeer]]) with the port it is at, decoded as a
    * [[NodeInfo]]; any missing or undecodable column is the `Left`.
    */
  private def peerOf(table: PeersTable, row: SystemRow, port: Port): Either[String, NodeInfo] =
    val addressColumn = table match
      case PeersTable.V2 => "native_address"
      case PeersTable.V1 => "rpc_address"
    for
      hostId      <- row.required("host_id", uuid)
      datacenter  <- row.required("data_center", text)
      rack        <- row.required("rack", text)
      tokens      <- row.required("tokens", set(text))
      advertised  <- row.required(addressColumn, inet)
      peerAddress <- row.get("peer", inet)
      address     <-
        if isWildcard(advertised) then
          peerAddress.toRight(s"$addressColumn is a wildcard and peer is missing")
        else Right(advertised)
      peerPort <- table match
        case PeersTable.V2 => row.required("native_port", portCodec)
        case PeersTable.V1 => Right(port)
      releaseVersion <- row.get("release_version", text)
      schemaVersion  <- row.get("schema_version", uuid)
    yield NodeInfo(
      hostId,
      SocketAddress(address, peerPort),
      datacenter,
      rack,
      parseTokens(tokens),
      releaseVersion,
      schemaVersion
    )

  /** The `system.local` and `system.peers*` columns of a node are read by these codecs: a port is
    * an `int` that is a valid port number.
    */
  private val portCodec: ValueCodec[Port] =
    int.eimap(number => Port.fromInt(number).toRight(s"$number is not a port number"))(_.value)

  /** `0.0.0.0` or `::`: the address a node advertises when it listens on every interface. */
  private def isWildcard(address: IpAddress): Boolean =
    address == ip"0.0.0.0" || address == ip"::"

  /** The entries of a `tokens` set that are decimal longs; others are left out. */
  private def parseTokens(texts: Set[String]): Set[Token] =
    texts.flatMap(text => Token.parse(text).toList)

  /** A failure to read `table` as the driver needs it. */
  private def malformed[F[_]: Temporal, A](table: String, reason: String): F[A] =
    Temporal[F].raiseError[A](MalformedSystemTable(table, reason))

  /** Runs `sql` at ONE and returns its rows; any result that is not Rows is malformed. */
  private def rowsOf[F[_]: Temporal](
      connection: Connection[F],
      table: String,
      sql: String
  ): F[List[SystemRow]] =
    connection.ask(Request.Query(sql, QueryParameters(Consistency.One))).flatMap {
      case Response.Result(ResultBody.Rows(metadata, rows)) =>
        SystemRow
          .all(metadata, rows)
          .fold(
            reason => malformed[F, List[SystemRow]](table, reason),
            found => Temporal[F].pure(found)
          )
      case Response.Result(result) =>
        malformed[F, List[SystemRow]](table, s"expected Rows, got ${resultName(result)}")
      case other =>
        malformed[F, List[SystemRow]](table, s"expected Rows, got ${other.opcode}")
    }

  /** The peers of `table`, every row that [[parsePeer]] accepts. */
  private def peersOf[F[_]: Temporal](
      connection: Connection[F],
      table: PeersTable
  ): F[List[NodeInfo]] =
    rowsOf(connection, table.name, s"SELECT * FROM ${table.name}").map(
      _.flatMap(row => parsePeer(table, row, connection.remote.port).toList)
    )

  /** One `system_schema.keyspaces` row: its name and replication. */
  private def keyspaceOf(row: SystemRow): Either[String, (String, Replication)] =
    for
      name    <- row.required("keyspace_name", text)
      options <- row.required("replication", map(text, text))
    yield name -> Replication.parse(options)
