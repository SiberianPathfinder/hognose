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

package hognose.cql

import cats.effect.{Ref, Resource, Temporal}
import cats.syntax.all.*
import com.comcast.ip4s.{Host, SocketAddress}
import fs2.{Chunk, Stream}
import fs2.io.net.Network
import scodec.Err
import scodec.bits.ByteVector
import hognose.core.{Connection, ConnectionConfig}
import hognose.cql.cluster.{Cluster, ClusterConfig, RoutingKey}
import hognose.core.net.RequestOptions
import hognose.protocol.{Consistency, ProtocolException, ProtocolVersion, Value}
import hognose.protocol.ProtocolVersion.V5
import hognose.protocol.message.{
  ColumnSpec,
  EventBody,
  EventType,
  QueryParameters,
  QueryValues,
  Request,
  Response,
  ResultBody,
  RowsMetadata
}
import hognose.protocol.types.DataType

/** Settings of a [[Session]].
  *
  * @param keyspace
  *   sent as `USE <keyspace>` when the session opens. It is CQL text: quote it yourself
  *   (`"\"MyKeyspace\""`) when it is case-sensitive.
  * @param defaults
  *   the options of statements that leave them unset; see [[SessionConfig.DefaultOptions]].
  * @param timestampGenerator
  *   `None` uses a fresh [[TimestampGenerator.monotonic]] per session.
  * @param preparedCacheSize
  *   prepared statements kept per session; the least recently used one is dropped beyond that.
  * @param telemetry
  *   OpenTelemetry spans and metrics for every request; see [[Telemetry]]. `None` records nothing.
  */
final case class SessionConfig[F[_]](
    connection: ConnectionConfig[F] = ConnectionConfig[F](),
    keyspace: Option[String] = None,
    defaults: StatementOptions = SessionConfig.DefaultOptions,
    timestampGenerator: Option[TimestampGenerator[F]] = None,
    preparedCacheSize: Int = 1024,
    telemetry: Option[Telemetry[F]] = None
)

object SessionConfig:
  /** `LOCAL_ONE`, pages of 5000 rows, not idempotent, no tracing, the connection's request timeout,
    * no serial consistency (the server's default, `SERIAL`).
    */
  val DefaultOptions: StatementOptions = StatementOptions(
    consistency = Some(Consistency.LocalOne),
    pageSize = Some(5000),
    idempotent = Some(false),
    tracing = Some(false)
  )

/** Runs statements on one node over one [[hognose.core.Connection]].
  *
  * '''How a statement runs.''' Its options are its own [[StatementOptions]] `orElse` the session's
  * defaults. Each request carries the consistency, the serial consistency when set, the next value
  * of the timestamp generator as `default_timestamp`, and a `RequestOptions` with the tracing flag
  * and the timeout.
  *   - A statement whose encoder has no columns is sent as a QUERY with no values, so DDL and `USE`
  *     are never prepared. For a [[Query]] the decoder is typechecked against the column specs of
  *     every Rows result, which a QUERY always carries.
  *   - Any other statement is prepared (see [[prepare]]) and sent as EXECUTE with the encoded
  *     values and in v5 the statement's `result_metadata_id`. Queries set `skip_metadata` in v5
  *     only; commands never set it, because the columns of a conditional write's result depend on
  *     whether it applied, so the server must describe them in every result.
  *   - Queries ask for pages of `pageSize` rows; commands send no page size.
  *   - The argument is encoded before anything is sent; failure raises [[EncodeException]].
  *
  * '''Results.''' A [[Query]] must get Rows, a [[Command]] may get Void, Rows (ignored),
  * SetKeyspace or SchemaChanged; anything else raises [[UnexpectedResult]]. A SetKeyspace result
  * (of any statement) sets [[keyspace]]. Rows are decoded in order with `decoder.decode(0, cells)`;
  * failure raises [[DecodeException]] with the row's index in the whole result. ERROR responses
  * raise [[hognose.core.CassandraError]], except as below.
  *
  * '''Prepared statements''' are cached by text and current [[keyspace]], and preparing typechecks
  * the codecs against the server's metadata (see [[prepare]]). When EXECUTE fails with Unprepared
  * (the server dropped the statement, e.g. after `ALTER TABLE`), the cache entry is invalidated,
  * the statement is prepared and typechecked again, and the request is sent once more with the new
  * id; a second Unprepared is raised. In v5 a Rows result with Metadata_changed has its new columns
  * typechecked against the decoder ([[TypecheckException]] when they do not fit) and its new
  * metadata id is used by every later EXECUTE of the statement, including the cache entry.
  */
trait Session[F[_]]:

  /** The protocol version of the connection. */
  def version: ProtocolVersion

  /** The keyspace unqualified names resolve in, as the server last reported it (SetKeyspace). */
  def keyspace: F[Option[String]]

  /** All rows of all pages. */
  def execute[A, B](query: Query[A, B])(args: A): F[List[B]]

  /** Runs the command; what the server sent along (coordinator, tracing id, warnings) is returned.
    */
  def execute[A](command: Command[A])(args: A): F[ExecutionInfo]

  /** Runs a conditional write and reads its `[applied]` column. When it did not apply, the columns
    * after `[applied]` are typechecked against `current` (they differ between results, so this
    * happens on every result) and decoded with it. A result that is not Rows starting with a
    * `[applied]` boolean raises [[UnexpectedResult]] with `"Void"`, `"Rows"`...
    */
  def executeConditional[A, B](command: Command[A], current: Decoder[B])(args: A): F[Conditional[B]]

  /** Runs the batch as one BATCH request; see [[Batch]]. When the server reports a prepared
    * statement of the batch unknown (Unprepared), the statements of the batch are prepared again
    * and the batch is sent once more. A result is not read, as for a command.
    */
  def execute(batch: Batch): F[ExecutionInfo]

  /** Like [[execute(batch*]], but reads the `[applied]` column of a conditional batch: `true` when
    * it applied. The current values of a failed batch are not decoded.
    */
  def executeConditional(batch: Batch): F[Boolean]

  /** Server events of the given types: REGISTERs them on the connection (the server answers READY),
    * then emits those events as they arrive, until the stream is stopped. Events of other types,
    * registered by other subscribers, are left out. A subscriber more than 1024 events behind holds
    * back every response of the connection, so consume what you subscribe to.
    */
  def events(types: Set[EventType]): Stream[F, EventBody]

  /** The row, if any; more than one raises [[UnexpectedRowCount]]. Reads pages of the usual size
    * until it has two rows: a small page would slow down aggregates, which Cassandra computes page
    * by page.
    */
  def option[A, B](query: Query[A, B])(args: A): F[Option[B]]

  /** The only row; none or more than one raises [[UnexpectedRowCount]]. Reads like [[option]]. */
  def unique[A, B](query: Query[A, B])(args: A): F[B]

  /** All rows, one page at a time; the next page is requested while the current one is consumed.
    */
  def stream[A, B](query: Query[A, B])(args: A): Stream[F, B]

  /** One page, starting at `from` (the first page when `None`), with how its request ran. */
  def page[A, B](query: Query[A, B])(args: A, from: Option[PagingState] = None): F[Page[B]]

  /** Prepares the query (or takes it from the cache) and typechecks the encoder against the bind
    * markers and the decoder against the result columns; [[TypecheckException]] when they do not
    * fit.
    */
  def prepare[A, B](query: Query[A, B]): F[PreparedQuery[F, A, B]]

  /** Like the query version, but the result columns are not checked: a command's rows (e.g. the
    * `[applied]` column of a conditional write) are not read.
    */
  def prepare[A](command: Command[A]): F[PreparedCommand[F, A]]

  /** Runs any CQL statement whose result is not known in advance, for consoles, browsers and other
    * tools: the untyped counterpart of the methods above.
    *
    * The statement is sent as a QUERY without values: it is never prepared, the prepared statement
    * cache is left alone and nothing is typechecked. Its options are `options` `orElse` the
    * session's defaults; Rows come one page of `pageSize` rows at a time, starting at `from` (the
    * first page when `None`), and [[Outcome.Rows.next]] continues it.
    *
    * Every cell is decoded by its column's type into a [[CqlValue]]; a cell that does not decode
    * becomes a [[CqlValue.Raw]] with the error, so one bad cell does not fail the page. A
    * SetKeyspace result sets [[keyspace]] as for any statement, on every connection of a cluster.
    * ERROR responses raise [[hognose.core.CassandraError]].
    */
  def run(
      cql: String,
      options: StatementOptions = StatementOptions.default,
      from: Option[PagingState] = None
  ): F[Outcome]

/** A prepared and typechecked query; runs as the [[Session]] methods of the same names. */
trait PreparedQuery[F[_], A, B]:
  def query: Query[A, B]
  def execute(args: A): F[List[B]]
  def option(args: A): F[Option[B]]
  def unique(args: A): F[B]
  def stream(args: A): Stream[F, B]
  def page(args: A, from: Option[PagingState] = None): F[Page[B]]

/** A prepared and typechecked command. */
trait PreparedCommand[F[_], A]:
  def command: Command[A]
  def execute(args: A): F[ExecutionInfo]

object Session:

  /** Connects to `address` and opens a session over the connection; see [[fromConnection]]. */
  def single[F[_]: Temporal: Network](
      address: SocketAddress[Host],
      config: SessionConfig[F] = SessionConfig[F]()
  ): Resource[F, Session[F]] =
    Connection.open[F](address, config.connection).flatMap(fromConnection(_, config))

  /** A session over an open connection, which it does not close. Runs `USE` when `config.keyspace`
    * is set, failing when the server rejects it.
    */
  def fromConnection[F[_]: Temporal](
      connection: Connection[F],
      config: SessionConfig[F] = SessionConfig[F]()
  ): Resource[F, Session[F]] =
    Resource
      .eval((Ref[F].of(config.keyspace), PreparedCache[F](config.preparedCacheSize)).tupled)
      .flatMap { (keyspace, cache) =>
        instrumented(new SingleExecutor(connection), keyspace, config)
          .evalMap(open(_, keyspace, cache, config))
      }

  /** A session over the nodes of a cluster, found through `contactPoints`; see
    * [[cluster.ClusterConfig]] for discovery, load balancing, retries and the rest.
    *
    * Each statement is sent to the nodes of its query plan in turn, as the retry policy decides;
    * when no node can run it, it fails with [[cluster.NoNodeAvailable]]. A statement whose result
    * is SchemaChanged returns once the nodes agree on the schema (or after
    * `schemaAgreementTimeout`). [[Session.events]] are those of the control connection, which
    * registers every type; [[Session.version]] is the version every connection uses, the one the
    * first control connection agreed on, or v4 when the cluster also has nodes older than Cassandra
    * 4.0. Such a node that joins later cannot be used by a session in v5.
    *
    * Fails with [[cluster.NoNodeAvailable]] when no contact point accepts a control connection.
    */
  def cluster[F[_]: Temporal: Network](
      contactPoints: List[SocketAddress[Host]],
      config: SessionConfig[F] = SessionConfig[F](),
      cluster: ClusterConfig = ClusterConfig()
  ): Resource[F, Session[F]] =
    for
      keyspace <- Resource.eval(Ref[F].of(config.keyspace))
      cache    <- Resource.eval(PreparedCache[F](config.preparedCacheSize))
      executor <- Cluster[F](contactPoints, config.connection, cluster, reprepare(keyspace, cache))
      observed <- instrumented(executor, keyspace, config)
      session  <- Resource.eval(open(observed, keyspace, cache, config))
    yield session

  /** `executor` with the telemetry of `config`, if any. */
  private def instrumented[F[_]: Temporal](
      executor: Executor[F],
      keyspace: Ref[F, Option[String]],
      config: SessionConfig[F]
  ): Resource[F, Executor[F]] =
    config.telemetry.fold(Resource.pure[F, Executor[F]](executor)) { telemetry =>
      Telemetry.instrument(telemetry, executor, keyspace.get)
    }

  /** Prepares the cached statements of the current keyspace on `connection`, failures ignored: a
    * node that comes (back) up gets them before it is asked to execute them.
    */
  private def reprepare[F[_]: Temporal](
      keyspace: Ref[F, Option[String]],
      cache: PreparedCache[F]
  )(connection: Connection[F]): F[Unit] =
    (keyspace.get, cache.keys).flatMapN { (current, keys) =>
      keys
        .filter(_.keyspace == current)
        .traverse_(key => connection.ask(Request.Prepare(key.statement)).attempt.void)
    }

  /** A new session over `executor`; runs `USE` when the config names a keyspace. */
  private def open[F[_]: Temporal](
      executor: Executor[F],
      keyspace: Ref[F, Option[String]],
      cache: PreparedCache[F],
      config: SessionConfig[F]
  ): F[Session[F]] =
    for
      timestamps <- config.timestampGenerator.fold(TimestampGenerator.monotonic[F])(generator =>
        Temporal[F].pure(generator)
      )
      session = new SessionImpl[F](executor, keyspace, cache, timestamps, config.defaults)
      _ <- config.keyspace.fold(Temporal[F].unit)(name =>
        session.execute(Command(s"USE $name", Void.codec))(Void).void
      )
    yield session

/** A session over an [[Executor]]; see [[Session]] for what each method does. */
private[cql] final class SessionImpl[F[_]](
    private[cql] val executor: Executor[F],
    private[cql] val keyspaces: Ref[F, Option[String]],
    private[cql] val cache: PreparedCache[F],
    private[cql] val timestamps: TimestampGenerator[F],
    private[cql] val defaults: StatementOptions
)(using F: Temporal[F])
    extends Session[F]:

  private val batches: BatchRun[F] = new BatchRun[F](this)

  def version: ProtocolVersion = executor.version

  def keyspace: F[Option[String]] = keyspaces.get

  def execute[A, B](query: Query[A, B])(args: A): F[List[B]] =
    encodeWith(query.sql, query.encoder, args).flatMap { values =>
      queryRun(query).flatMap(_.collect(values))
    }

  def execute[A](command: Command[A])(args: A): F[ExecutionInfo] =
    encodeWith(command.sql, command.encoder, args).flatMap { values =>
      commandRun(command).flatMap(_.run(values))
    }

  def option[A, B](query: Query[A, B])(args: A): F[Option[B]] =
    encodeWith(query.sql, query.encoder, args).flatMap { values =>
      queryRun(query).flatMap(_.atMostOne(values))
    }

  def unique[A, B](query: Query[A, B])(args: A): F[B] =
    encodeWith(query.sql, query.encoder, args).flatMap { values =>
      queryRun(query).flatMap(_.exactlyOne(values))
    }

  def stream[A, B](query: Query[A, B])(args: A): Stream[F, B] =
    Stream.eval(encodeWith(query.sql, query.encoder, args)).flatMap { values =>
      Stream.eval(queryRun(query)).flatMap(_.pages(values))
    }

  def page[A, B](query: Query[A, B])(args: A, from: Option[PagingState]): F[Page[B]] =
    encodeWith(query.sql, query.encoder, args).flatMap { values =>
      queryRun(query).flatMap(_.pageOf(values, from, 0))
    }

  def prepare[A, B](query: Query[A, B]): F[PreparedQuery[F, A, B]] =
    prepareQuery(query).map(run => run: PreparedQuery[F, A, B])

  def prepare[A](command: Command[A]): F[PreparedCommand[F, A]] =
    prepareCommand(command).map(run => run: PreparedCommand[F, A])

  def executeConditional[A, B](command: Command[A], current: Decoder[B])(
      args: A
  ): F[Conditional[B]] =
    encodeWith(command.sql, command.encoder, args).flatMap { values =>
      commandRun(command).flatMap(_.conditional(values, current))
    }

  def execute(batch: Batch): F[ExecutionInfo] = batches.execute(batch)

  def executeConditional(batch: Batch): F[Boolean] = batches.executeConditional(batch)

  def events(types: Set[EventType]): Stream[F, EventBody] = executor.events(types)

  def run(cql: String, options: StatementOptions, from: Option[PagingState]): F[Outcome] =
    val resolved = options.orElse(defaults)
    send(cql, resolved, Nil, resolved.pageSize, from, None, skipMetadata = false).flatMap {
      executed =>
        val info = executed.info
        executed.response match
          case Response.Result(ResultBody.Rows(metadata, rows)) =>
            metadata.columns match
              case Some(columns) =>
                F.pure[Outcome](
                  Outcome.Rows(
                    columns,
                    decodeCells(columns, rows),
                    metadata.pagingState.map(PagingState(_)),
                    info
                  )
                )
              case None => fail[Outcome](UnexpectedResult(cql, "Rows without metadata"))
          case Response.Result(ResultBody.Void)              => F.pure[Outcome](Outcome.Done(info))
          case Response.Result(ResultBody.SetKeyspace(name)) =>
            setKeyspace(name).as[Outcome](Outcome.KeyspaceSet(name, info))
          case Response.Result(ResultBody.SchemaChanged(change)) =>
            F.pure[Outcome](Outcome.SchemaChanged(change, info))
          case Response.Result(result) => fail[Outcome](UnexpectedResult(cql, resultName(result)))
          case other                   => unexpectedResponse[Outcome](other, "RESULT")
    }

  /** The cells of `rows` as values of their columns' types, with one decoder per column. */
  private def decodeCells(
      columns: List[ColumnSpec],
      rows: Vector[Vector[Option[ByteVector]]]
  ): Vector[Vector[Option[CqlValue]]] =
    val readers = columns.map(column => CqlValue.readerOf(column.dataType)).toVector
    rows.map { cells =>
      cells.zipWithIndex.map { (cell, index) =>
        cell.map(bytes =>
          readers.lift(index) match
            case Some(read) => read(bytes)
            case None       =>
              CqlValue.Raw(DataType.Blob, bytes, Some(s"no column for cell $index of the row"))
        )
      }
    }

  /** A SetKeyspace result: the session's keyspace is now `name`. */
  private[cql] def setKeyspace(name: String): F[Unit] =
    keyspaces.set(Some(name)) *> executor.keyspaceChanged(name)

  /** The `[applied]` boolean of the first row, with the columns and cells after it. */
  private[cql] def appliedOf(
      sql: String,
      metadata: RowsMetadata,
      rows: Vector[Vector[Option[ByteVector]]]
  ): F[Applied] =
    (metadata.columns, rows.headOption) match
      case (Some(ColumnSpec(_, _, "[applied]", DataType.Boolean) :: rest), Some(row)) =>
        row.toList match
          case first :: others =>
            F.fromEither(
              codec.all.boolean.decode(0, List(first)).left.map(DecodeException(sql, 0, _))
            ).map(applied => (applied, rest, others))
          case Nil => fail[Applied](UnexpectedResult(sql, "Rows"))
      case _ => fail[Applied](UnexpectedResult(sql, "Rows"))

  /** The columns after `[applied]` of a conditional write that did not apply, typechecked against
    * `decoder` and decoded; no columns means no current values.
    */
  private def currentValues[B](
      sql: String,
      decoder: Decoder[B],
      columns: List[ColumnSpec],
      cells: List[Option[ByteVector]]
  ): F[Conditional[B]] =
    F.fromEither(Typecheck.check(sql, Nil, Nil, decoder.types, columns)).flatMap { _ =>
      F.fromEither(decoder.decode(1, cells).left.map(DecodeException(sql, 0, _)))
        .map[Conditional[B]](current => Conditional.NotApplied(Some(current)))
    }

  /** The argument is encoded before anything is sent, so a failure sends nothing. */
  private[cql] def encodeWith[A](sql: String, encoder: Encoder[A], args: A): F[List[Value]] =
    F.fromEither(encoder.encode(args).left.map(EncodeException(sql, _)))

  private[cql] def fail[A](error: Throwable): F[A] = F.raiseError[A](error)

  private[cql] def unexpectedResponse[A](response: Response, expected: String): F[A] =
    fail(ProtocolException(Err(s"expected $expected, got ${response.opcode}")))

  /** A statement without markers runs as a QUERY, so it is not prepared. */
  private def queryRun[A, B](query: Query[A, B]): F[QueryRun[A, B]] =
    if query.encoder.length == 0 then F.pure(new QueryRun(query, None))
    else prepareQuery(query)

  private def commandRun[A](command: Command[A]): F[CommandRun[A]] =
    if command.encoder.length == 0 then F.pure(new CommandRun(command, None))
    else prepareCommand(command)

  private def prepareQuery[A, B](query: Query[A, B]): F[QueryRun[A, B]] =
    prepared(query.sql, query.encoder.types, Some(query.decoder.types)).map { handle =>
      new QueryRun(query, Some(handle))
    }

  private def prepareCommand[A](command: Command[A]): F[CommandRun[A]] =
    prepared(command.sql, command.encoder.types, None).map { handle =>
      new CommandRun(command, Some(handle))
    }

  /** Prepares `sql` (from the cache when possible), typechecks it, and holds the statement in a new
    * [[Prepared]]. `decoder` is None for a command, whose result columns are not checked.
    */
  private[cql] def prepared(
      sql: String,
      encoder: List[DataType],
      decoder: Option[List[DataType]]
  ): F[Prepared[F]] =
    val check: PreparedStatement => Either[TypecheckException, Unit] = statement =>
      val expected: (List[DataType], List[ColumnSpec]) = decoder match
        case Some(types) => (types, statement.resultColumns)
        case None        => (Nil, Nil)
      Typecheck.check(sql, encoder, statement.variables, expected._1, expected._2)
    keyspaces.get.flatMap { keyspace =>
      val key = PreparedCache.Key(sql, keyspace)
      cache.get(key)(executor.prepare(sql).flatMap(preparedOf(sql))).flatMap { statement =>
        F.fromEither(check(statement)) *>
          Ref[F].of(Current(key, statement)).map(Prepared(_, check))
      }
    }

  /** Prepares the statement of `prepared` again on `connection`, after that node reported its
    * prepared id `id` unknown, typechecks it, and keeps it, in the cache too (unless another fiber
    * cached a statement for it meanwhile). Nothing happens when the statement's id is not `id`:
    * then it was prepared again meanwhile.
    *
    * The session may have moved to another keyspace since the statement was prepared, where its
    * unqualified names mean other tables. In v5 the PREPARE then names the old keyspace; v4 cannot,
    * so a statement that now resolves in another keyspace, or does not tell, fails with
    * [[KeyspaceChanged]].
    */
  private[cql] def reprepare(
      prepared: Prepared[F]
  )(connection: Connection[F], id: ByteVector): F[Unit] =
    prepared.current.get.flatMap { cur =>
      if cur.statement.id != id then F.unit
      else
        val sql = cur.key.statement
        for
          now <- keyspaces.get
          moved    = cur.key.keyspace.isDefined && now != cur.key.keyspace
          keyspace = cur.key.keyspace.filter(_ => moved && version == V5)
          statement <- connection.ask(Request.Prepare(sql, keyspace)).flatMap(preparedOf(sql))
          same = keyspaceOf(statement) == keyspaceOf(cur.statement) &&
            (keyspaceOf(statement).isDefined || keyspace.isDefined || !moved)
          _ <- fail[Unit](KeyspaceChanged(sql, cur.key.keyspace, now)).unlessA(same)
          _ <- F.fromEither(prepared.check(statement))
          _ <- cache.invalidate(cur.key, id)
          _ <- cache.get(cur.key)(F.pure(statement))
          _ <- prepared.current.set(Current(cur.key, statement))
        yield ()
    }

  /** The keyspace of the table a prepared statement is on; None when it has no markers or columns.
    */
  private def keyspaceOf(statement: PreparedStatement): Option[String] =
    statement.variables.headOption.orElse(statement.resultColumns.headOption).map(_.keyspace)

  /** Where the partition of a prepared statement's encoded `values` lives, when the statement has
    * partition key indices and every partition key value is set.
    */
  private[cql] def routingOf(statement: PreparedStatement, values: List[Value]): Option[Routing] =
    for
      keyspace <- statement.variables.headOption.map(_.keyspace)
      key      <- RoutingKey.of(statement.partitionKeyIndices, values)
    yield Routing(keyspace, key)

  /** The statement of a PREPARE response, which must be a Prepared result. */
  private def preparedOf(sql: String)(response: Response): F[PreparedStatement] =
    response match
      case Response.Result(ResultBody.Prepared(id, resultMetadataId, metadata, resultMetadata)) =>
        F.pure(
          PreparedStatement(
            id,
            resultMetadataId,
            metadata.columns,
            metadata.partitionKeyIndices,
            resultMetadata.columns.getOrElse(Nil)
          )
        )
      case Response.Result(result) =>
        fail[PreparedStatement](UnexpectedResult(sql, resultName(result)))
      case other => unexpectedResponse[PreparedStatement](other, "RESULT")

  /** One request for a statement: a QUERY when `current` is None, else an EXECUTE of the
    * statement's current id. The parameters, timestamp included, are fixed before the first
    * attempt.
    */
  private def send(
      sql: String,
      options: StatementOptions,
      values: List[Value],
      pageSize: Option[Int],
      from: Option[PagingState],
      current: Option[Prepared[F]],
      skipMetadata: Boolean
  ): F[Executed] =
    val requestOptions = requestOptionsOf(options)
    val idempotent     = options.idempotent.getOrElse(false)
    current match
      case None =>
        parameters(options, values, false, pageSize, from).flatMap { params =>
          val request = Request.Query(sql, params)
          executor.run(Exchange(sql, F.pure(request), requestOptions, idempotent, None, None))
        }
      case Some(prepared) =>
        (parameters(options, values, skipMetadata, pageSize, from), prepared.current.get).flatMapN {
          (params, first) =>
            val build = prepared.current.get.map { cur =>
              Request.Execute(cur.statement.id, cur.statement.resultMetadataId, params)
            }
            executor.run(
              Exchange(
                sql,
                build,
                requestOptions,
                idempotent,
                routingOf(first.statement, values),
                Some(reprepare(prepared))
              )
            )
        }

  /** The tracing flag and timeout of a request. */
  private[cql] def requestOptionsOf(options: StatementOptions): RequestOptions =
    RequestOptions(tracing = options.tracing.getOrElse(false), timeout = options.timeout)

  /** The `<query_parameters>` of a request, with the next timestamp of the generator. */
  private def parameters(
      options: StatementOptions,
      values: List[Value],
      skipMetadata: Boolean,
      pageSize: Option[Int],
      from: Option[PagingState]
  ): F[QueryParameters] =
    timestamps.next.map { timestamp =>
      QueryParameters(
        consistency = options.consistency.getOrElse(Consistency.LocalOne),
        values = QueryValues.Positional(values),
        skipMetadata = skipMetadata,
        pageSize = pageSize,
        pagingState = from.map(_.bytes),
        serialConsistency = options.serialConsistency,
        defaultTimestamp = timestamp
      )
    }

  /** Stores the id and columns of a Metadata_changed result in the statement and in the cache. */
  private def adopt(prepared: Prepared[F], id: ByteVector, columns: List[ColumnSpec]): F[Unit] =
    prepared.current.get.flatMap { cur =>
      val updated = cur.statement.copy(resultMetadataId = Some(id), resultColumns = columns)
      cache.replace(cur.key, updated) *> prepared.current.set(Current(cur.key, updated))
    }

  /** Metadata_changed of a Rows result, taken over without checking any decoder. */
  private def adoptChange(current: Option[Prepared[F]], metadata: RowsMetadata): F[Unit] =
    (current, metadata.newMetadataId, metadata.columns) match
      case (Some(prepared), Some(id), Some(columns)) => adopt(prepared, id, columns)
      case _                                         => F.unit

  /** A query: a QUERY when `current` is None, else EXECUTE of the prepared statement. */
  private final class QueryRun[A, B](val query: Query[A, B], current: Option[Prepared[F]])
      extends PreparedQuery[F, A, B]:

    def execute(args: A): F[List[B]] = encodeWith(query.sql, query.encoder, args).flatMap(collect)

    def option(args: A): F[Option[B]] =
      encodeWith(query.sql, query.encoder, args).flatMap(atMostOne)

    def unique(args: A): F[B] = encodeWith(query.sql, query.encoder, args).flatMap(exactlyOne)

    def stream(args: A): Stream[F, B] =
      Stream.eval(encodeWith(query.sql, query.encoder, args)).flatMap(pages)

    def page(args: A, from: Option[PagingState]): F[Page[B]] =
      encodeWith(query.sql, query.encoder, args).flatMap(pageOf(_, from, 0))

    /** All rows of the encoded arguments `values`. */
    def collect(values: List[Value]): F[List[B]] =
      pageOf(values, None, 0).flatMap { page =>
        page.next match
          case None       => F.pure(page.rows)
          case Some(next) =>
            pageChunks(values, Cursor(Some(next), page.rows.size)).prefetch.unchunks.compile.toList
              .map(page.rows ++ _)
      }

    /** The row, if any; the second row is read only to tell too many rows apart. */
    def atMostOne(values: List[Value]): F[Option[B]] =
      firstTwo(values).flatMap {
        case Nil       => F.pure[Option[B]](None)
        case List(row) => F.pure[Option[B]](Some(row))
        case rows => fail[Option[B]](UnexpectedRowCount(query.sql, "at most one row", rows.size))
      }

    /** The only row. */
    def exactlyOne(values: List[Value]): F[B] =
      firstTwo(values).flatMap {
        case List(row) => F.pure[B](row)
        case rows      => fail[B](UnexpectedRowCount(query.sql, "exactly one row", rows.size))
      }

    /** The rows of `values` page by page; the next page is requested while the current one is read.
      */
    def pages(values: List[Value]): Stream[F, B] =
      pageChunks(values, Cursor(None, 0)).prefetch.unchunks

    /** The pages of `values` in order from `start`, each requested only when the previous one is
      * consumed.
      */
    private def pageChunks(values: List[Value], start: Cursor): Stream[F, Chunk[B]] =
      Stream.unfoldLoopEval[F, Cursor, Chunk[B]](start) { cursor =>
        pageOf(values, cursor.from, cursor.rowsBefore).map { page =>
          val next = page.next.map(ps => Cursor(Some(ps), cursor.rowsBefore + page.rows.size))
          (Chunk.from(page.rows), next)
        }
      }

    /** One page from `from`; `first` is the index of its first row in the whole result. */
    def pageOf(values: List[Value], from: Option[PagingState], first: Int): F[Page[B]] =
      send(query.sql, resolved, values, resolved.pageSize, from, current, version == V5)
        .flatMap(readRows(_, first))

    private def resolved: StatementOptions = query.options.orElse(defaults)

    /** Page by page until there are two rows, so that a first page of two or more is the only
      * request.
      */
    private def firstTwo(values: List[Value]): F[List[B]] =
      def go(from: Option[PagingState], first: Int, before: List[B]): F[List[B]] =
        pageOf(values, from, first).flatMap { page =>
          val rows = before ++ page.rows.take(2 - before.size)
          if rows.size == 2 || page.next.isEmpty then F.pure(rows)
          else go(page.next, first + page.rows.size, rows)
        }
      go(None, 0, Nil)

    private def readRows(executed: Executed, first: Int): F[Page[B]] =
      executed.response match
        case Response.Result(ResultBody.Rows(metadata, rows)) =>
          checkRows(metadata) *> decodeRows(rows, first).map(
            Page(_, metadata.pagingState.map(PagingState(_)), executed.info)
          )
        case Response.Result(ResultBody.SetKeyspace(name)) =>
          setKeyspace(name) *> fail[Page[B]](UnexpectedResult(query.sql, "SetKeyspace"))
        case Response.Result(result) =>
          fail[Page[B]](UnexpectedResult(query.sql, resultName(result)))
        case other => unexpectedResponse[Page[B]](other, "RESULT")

    /** A simple query checks the decoder against the columns of every result; a prepared one checks
      * the new columns of Metadata_changed and keeps them.
      */
    private def checkRows(metadata: RowsMetadata): F[Unit] =
      (current, metadata.newMetadataId, metadata.columns) match
        case (None, _, Some(columns))          => typecheck(columns)
        case (Some(_), Some(_), Some(columns)) =>
          typecheck(columns) *> adoptChange(current, metadata)
        case _ => F.unit

    private def typecheck(columns: List[ColumnSpec]): F[Unit] =
      F.fromEither(Typecheck.check(query.sql, Nil, Nil, query.decoder.types, columns))

    /** Each row in place with [[Decoder.decodeAt]]; a row of another width than the decoder's goes
      * through [[Decoder.decode]], which reports it.
      */
    private def decodeRows(rows: Vector[Vector[Option[ByteVector]]], first: Int): F[List[B]] =
      val decoder = query.decoder
      val width   = decoder.length
      val decoded = List.newBuilder[B]
      @annotation.tailrec
      def loop(index: Int): Either[DecodeException, List[B]] =
        if index == rows.size then Right(decoded.result())
        else
          val cells = rows(index)
          val row   =
            if cells.size == width then decoder.decodeAt(cells, 0)
            else decoder.decode(0, cells.toList)
          row match
            case Right(b) =>
              decoded += b
              loop(index + 1)
            case Left(error) => Left(DecodeException(query.sql, first + index, error))
      F.fromEither(loop(0))

  /** A command: a QUERY when `current` is None, else EXECUTE of the prepared statement. */
  private final class CommandRun[A](val command: Command[A], current: Option[Prepared[F]])
      extends PreparedCommand[F, A]:

    def execute(args: A): F[ExecutionInfo] =
      encodeWith(command.sql, command.encoder, args).flatMap(run)

    /** The response to the encoded `values`, as sent for a command: commands never skip metadata,
      * because the columns of a conditional write's result depend on whether it applied.
      */
    private def exchange(values: List[Value]): F[Executed] =
      send(
        command.sql,
        command.options.orElse(defaults),
        values,
        None,
        None,
        current,
        skipMetadata = false
      )

    /** Sends the encoded `values`; the answer is not read, apart from its keyspace or metadata. */
    def run(values: List[Value]): F[ExecutionInfo] =
      exchange(values).flatMap { executed =>
        val info = executed.info
        executed.response match
          case Response.Result(ResultBody.Void | ResultBody.SchemaChanged(_)) => F.pure(info)
          case Response.Result(ResultBody.Rows(metadata, _))                  =>
            adoptChange(current, metadata).as(info)
          case Response.Result(ResultBody.SetKeyspace(name)) => setKeyspace(name).as(info)
          case Response.Result(result)                       =>
            fail[ExecutionInfo](UnexpectedResult(command.sql, resultName(result)))
          case other => unexpectedResponse[ExecutionInfo](other, "RESULT")
      }

    /** Reads the `[applied]` column of a conditional write's result; see
      * [[Session.executeConditional]].
      */
    def conditional[B](values: List[Value], decoder: Decoder[B]): F[Conditional[B]] =
      exchange(values).map(_.response).flatMap {
        case Response.Result(ResultBody.Rows(metadata, rows)) =>
          adoptChange(current, metadata) *> appliedOf(command.sql, metadata, rows).flatMap {
            case (true, _, _)            => F.pure[Conditional[B]](Conditional.Applied)
            case (false, Nil, _)         => F.pure[Conditional[B]](Conditional.NotApplied(None))
            case (false, columns, cells) => currentValues(command.sql, decoder, columns, cells)
          }
        case Response.Result(ResultBody.SetKeyspace(name)) =>
          setKeyspace(name) *> fail[Conditional[B]](UnexpectedResult(command.sql, "SetKeyspace"))
        case Response.Result(result) =>
          fail[Conditional[B]](UnexpectedResult(command.sql, resultName(result)))
        case other => unexpectedResponse[Conditional[B]](other, "RESULT")
      }

/** A statement's prepared state: the current statement, and the typecheck every statement prepared
  * for it again must pass.
  */
private[cql] final case class Prepared[F[_]](
    current: Ref[F, Current],
    check: PreparedStatement => Either[TypecheckException, Unit]
)

/** The statement a prepared query or command runs as, with the cache key it was prepared under. */
private[cql] final case class Current(key: PreparedCache.Key, statement: PreparedStatement)

/** Where the next page starts, and how many rows the earlier pages had. */
private final case class Cursor(from: Option[PagingState], rowsBefore: Int)

/** The `[applied]` value of a conditional result's first row, with the columns and cells after it.
  */
private[cql] type Applied = (Boolean, List[ColumnSpec], List[Option[ByteVector]])

/** The name of a RESULT kind, as [[UnexpectedResult]] shows it. */
private[cql] def resultName(result: ResultBody): String = result match
  case ResultBody.Void                 => "Void"
  case ResultBody.Rows(_, _)           => "Rows"
  case ResultBody.SetKeyspace(_)       => "SetKeyspace"
  case ResultBody.Prepared(_, _, _, _) => "Prepared"
  case ResultBody.SchemaChanged(_)     => "SchemaChanged"
