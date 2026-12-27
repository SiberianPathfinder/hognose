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

import cats.effect.IO
import cats.syntax.all.*
import com.comcast.ip4s.*
import scodec.bits.*
import hognose.cql.codec.all.*
import hognose.core.{CassandraError, ConnectionConfig}
import hognose.core.testkit.{MockPeer, MockServer, Received}
import hognose.protocol.{Consistency, ProtocolVersion, Value}
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.message.*
import hognose.protocol.types.DataType

import scala.concurrent.duration.*

/** The requests a [[Session]] sends and how it reads the answers, against a scripted
  * [[MockServer]]. Each test scripts the server side request by request. Do not edit to make an
  * implementation pass: if an expectation here disagrees with the code, the code is wrong.
  */
class SessionGoldenSuite extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 60.seconds

  private val Timestamp = 42L

  private val fixedTimestamps: TimestampGenerator[IO] = new TimestampGenerator[IO]:
    def next: IO[Option[Long]] = IO.pure(Some(Timestamp))

  private def config(version: ProtocolVersion): SessionConfig[IO] =
    SessionConfig[IO](
      connection = ConnectionConfig[IO](
        protocolVersion = Some(version),
        connectTimeout = 2.seconds,
        requestTimeout = 2.seconds,
        heartbeatInterval = None
      ),
      timestampGenerator = Some(fixedTimestamps)
    )

  /** Runs the scripted server next to a session; both sides must finish. */
  private def withSession[A](version: ProtocolVersion, cfg: Option[SessionConfig[IO]] = None)(
      server: MockPeer => IO[Unit]
  )(client: Session[IO] => IO[A]): IO[A] =
    val sessionConfig = cfg.getOrElse(config(version))
    MockServer.resource
      .use { srv =>
        val serverSide =
          srv.nextPeer().flatMap(peer => peer.handshake(List(version)) *> server(peer))
        val clientSide = Session.single[IO](srv.address, sessionConfig).use(client)
        (serverSide, clientSide).parTupled.map(_._2)
      }
      .timeout(30.seconds)

  private def column(name: String, dataType: DataType): ColumnSpec =
    ColumnSpec("ks", "users", name, dataType)

  private val idColumn   = column("id", DataType.Int)
  private val nameColumn = column("name", DataType.Varchar)

  private def int32(n: Int): ByteVector   = ByteVector.fromInt(n)
  private def utf8(s: String): ByteVector = ByteVector(s.getBytes("UTF-8"))

  private def rows(
      columns: Option[List[ColumnSpec]],
      cells: List[List[Option[ByteVector]]],
      pagingState: Option[ByteVector] = None,
      newMetadataId: Option[ByteVector] = None,
      columnCount: Int = 1
  ): Response =
    Response.Result(
      ResultBody.Rows(
        RowsMetadata(columnCount, pagingState, columns, newMetadataId),
        cells.map(_.toVector).toVector
      )
    )

  private def names(values: String*): Response =
    rows(Some(List(nameColumn)), values.toList.map(v => List(Some(utf8(v)))))

  private def namesWithoutMetadata(values: String*): Response =
    rows(None, values.toList.map(v => List(Some(utf8(v)))))

  private def prepared(
      id: ByteVector,
      resultMetadataId: Option[ByteVector],
      variables: List[ColumnSpec],
      result: List[ColumnSpec]
  ): Response =
    Response.Result(
      ResultBody.Prepared(
        id,
        resultMetadataId,
        PreparedMetadata(Nil, variables),
        if result.isEmpty then RowsMetadata.empty else RowsMetadata(result.size, None, Some(result))
      )
    )

  private def error(kind: ErrorKind): Response = Response.Error(ErrorBody(kind, "boom"))

  private val void: Response = Response.Result(ResultBody.Void)

  /** The parameters every request of a session with the default options carries. */
  private def defaults(
      values: List[Value] = Nil,
      pageSize: Option[Int] = Some(5000),
      skipMetadata: Boolean = false
  ): QueryParameters =
    QueryParameters(
      consistency = Consistency.LocalOne,
      values = QueryValues.Positional(values),
      skipMetadata = skipMetadata,
      pageSize = pageSize,
      defaultTimestamp = Some(Timestamp)
    )

  private def next(peer: MockPeer): IO[Received] = peer.nextRequest()

  /** Reads the next request, checks it equals `expected`, and answers `response`. */
  private def answer(peer: MockPeer, expected: Request, response: Response): IO[Unit] =
    next(peer).flatMap { received =>
      IO(assertEquals(received.request, expected)) *> peer.respond(received, response)
    }

  private val selectByIdSql = "SELECT name FROM users WHERE id = ?"
  private val selectById    = cql"SELECT name FROM users WHERE id = $int".query(text)
  private val selectAll     = cql"SELECT name FROM users".query(text)

  private def prepareSelectById(peer: MockPeer, version: ProtocolVersion, id: ByteVector) =
    answer(
      peer,
      Request.Prepare(selectByIdSql),
      prepared(
        id,
        Option.when(version == V5)(hex"aa"),
        List(idColumn),
        List(nameColumn)
      )
    )

  private def executeById(
      version: ProtocolVersion,
      id: ByteVector,
      key: Int,
      metadataId: ByteVector = hex"aa",
      pageSize: Option[Int] = Some(5000),
      pagingState: Option[ByteVector] = None
  ): Request =
    Request.Execute(
      id,
      Option.when(version == V5)(metadataId),
      defaults(
        values = List(Value.Present(int32(key))),
        pageSize = pageSize,
        skipMetadata = version == V5
      ).copy(pagingState = pagingState)
    )

  test("a statement without markers is a QUERY with the session's defaults"):
    withSession(V4)(peer =>
      answer(peer, Request.Query("SELECT name FROM users", defaults()), names("a", "b"))
    )(_.execute(selectAll)(Void)).assertEquals(List("a", "b"))

  test("a command without markers sends no page size"):
    withSession(V4)(peer =>
      answer(peer, Request.Query("TRUNCATE users", defaults(pageSize = None)), void)
    )(_.execute(cql"TRUNCATE users".command)(Void))

  test("statement options override the defaults"):
    val quorum = selectAll.withOptions(
      _.copy(
        consistency = Some(Consistency.Quorum),
        serialConsistency = Some(Consistency.LocalSerial),
        pageSize = Some(10)
      )
    )
    withSession(V4)(peer =>
      answer(
        peer,
        Request.Query(
          "SELECT name FROM users",
          defaults(pageSize = Some(10)).copy(
            consistency = Consistency.Quorum,
            serialConsistency = Some(Consistency.LocalSerial)
          )
        ),
        names("a")
      )
    )(_.execute(quorum)(Void)).assertEquals(List("a"))

  test("the server timestamp generator sends no default_timestamp"):
    val cfg = config(V4).copy(timestampGenerator = Some(TimestampGenerator.server[IO]))
    withSession(V4, Some(cfg))(peer =>
      answer(
        peer,
        Request.Query("TRUNCATE users", defaults(pageSize = None).copy(defaultTimestamp = None)),
        void
      )
    )(_.execute(cql"TRUNCATE users".command)(Void))

  test("v4: a statement with markers is prepared once, then executed with its values"):
    withSession(V4) { peer =>
      prepareSelectById(peer, V4, hex"01") *>
        answer(peer, executeById(V4, hex"01", 1), names("a")) *>
        answer(peer, executeById(V4, hex"01", 2), names("b"))
    } { session =>
      (session.execute(selectById)(1), session.execute(selectById)(2)).tupled
    }.assertEquals((List("a"), List("b")))

  test("v5: EXECUTE carries the result metadata id and skips metadata"):
    withSession(V5) { peer =>
      prepareSelectById(peer, V5, hex"01") *>
        answer(peer, executeById(V5, hex"01", 1), namesWithoutMetadata("a"))
    }(_.execute(selectById)(1)).assertEquals(List("a"))

  test("prepare typechecks the encoder and the decoder, and sends nothing more on failure"):
    val wrongKey = cql"SELECT name FROM users WHERE id = $bigint".query(text)
    withSession(V4) { peer =>
      answer(
        peer,
        Request.Prepare(selectByIdSql),
        prepared(hex"01", None, List(idColumn), List(nameColumn))
      ) *>
        answer(peer, Request.Query("SELECT name FROM users", defaults()), names("a"))
    } { session =>
      session.execute(wrongKey)(1L).attempt.flatMap { result =>
        IO(assert(result.left.exists(_.isInstanceOf[TypecheckException]), result)) *>
          session.execute(selectAll)(Void)
      }
    }.assertEquals(List("a"))

  test("a command is typechecked on its markers only"):
    val insert = cql"INSERT INTO users (id) VALUES ($int) IF NOT EXISTS".command
    val sql    = "INSERT INTO users (id) VALUES (?) IF NOT EXISTS"
    withSession(V4) { peer =>
      answer(
        peer,
        Request.Prepare(sql),
        prepared(hex"02", None, List(idColumn), List(column("[applied]", DataType.Boolean)))
      ) *>
        answer(
          peer,
          Request.Execute(hex"02", None, defaults(List(Value.Present(int32(7))), pageSize = None)),
          rows(Some(List(column("[applied]", DataType.Boolean))), List(List(Some(hex"01"))))
        )
    }(_.execute(insert)(7))

  test("Unprepared: prepare again and retry once with the new id"):
    withSession(V4) { peer =>
      prepareSelectById(peer, V4, hex"01") *>
        answer(peer, executeById(V4, hex"01", 1), error(ErrorKind.Unprepared(hex"01"))) *>
        prepareSelectById(peer, V4, hex"02") *>
        answer(peer, executeById(V4, hex"02", 1), names("a")) *>
        answer(peer, executeById(V4, hex"02", 2), names("b"))
    } { session =>
      (session.execute(selectById)(1), session.execute(selectById)(2)).tupled
    }.assertEquals((List("a"), List("b")))

  test("Unprepared twice is raised"):
    withSession(V4) { peer =>
      prepareSelectById(peer, V4, hex"01") *>
        answer(peer, executeById(V4, hex"01", 1), error(ErrorKind.Unprepared(hex"01"))) *>
        prepareSelectById(peer, V4, hex"02") *>
        answer(peer, executeById(V4, hex"02", 1), error(ErrorKind.Unprepared(hex"02")))
    }(_.execute(selectById)(1).attempt).map { result =>
      assert(
        result.left.exists {
          case e: CassandraError => e.kind == ErrorKind.Unprepared(hex"02")
          case _                 => false
        },
        result
      )
    }

  test("v5 Metadata_changed: the new metadata id is used from then on"):
    withSession(V5) { peer =>
      prepareSelectById(peer, V5, hex"01") *>
        answer(
          peer,
          executeById(V5, hex"01", 1),
          rows(Some(List(nameColumn)), List(List(Some(utf8("a")))), newMetadataId = Some(hex"bb"))
        ) *>
        answer(peer, executeById(V5, hex"01", 2, metadataId = hex"bb"), namesWithoutMetadata("b"))
    } { session =>
      (session.execute(selectById)(1), session.execute(selectById)(2)).tupled
    }.assertEquals((List("a"), List("b")))

  test("v5 Metadata_changed with columns that do not fit the decoder fails the typecheck"):
    withSession(V5) { peer =>
      prepareSelectById(peer, V5, hex"01") *>
        answer(
          peer,
          executeById(V5, hex"01", 1),
          rows(
            Some(List(column("name", DataType.Int))),
            List(List(Some(int32(5)))),
            newMetadataId = Some(hex"bb")
          )
        )
    }(_.execute(selectById)(1).attempt).map { result =>
      assert(result.left.exists(_.isInstanceOf[TypecheckException]), result)
    }

  test("a simple query typechecks the decoder against the rows' metadata"):
    withSession(V4)(peer =>
      answer(peer, Request.Query("SELECT name FROM users", defaults()), names("a"))
    )(_.execute(cql"SELECT name FROM users".query(int))(Void).attempt).map { result =>
      assert(result.left.exists(_.isInstanceOf[TypecheckException]), result)
    }

  test("concurrent executions of a new statement share one PREPARE"):
    withSession(V4) { peer =>
      for
        prepare <- next(peer)
        _       <- IO(assertEquals(prepare.request, Request.Prepare(selectByIdSql)))
        _       <- IO.sleep(200.millis)
        _       <- peer.respond(prepare, prepared(hex"01", None, List(idColumn), List(nameColumn)))
        first   <- next(peer)
        second  <- next(peer)
        _       <- IO(
          assertEquals(
            Set(first.request, second.request),
            Set(executeById(V4, hex"01", 1), executeById(V4, hex"01", 2))
          )
        )
        _ <- peer.respond(first, names("x"))
        _ <- peer.respond(second, names("x"))
        _ <- answer(peer, Request.Query("SELECT name FROM users", defaults()), names("done"))
      yield ()
    } { session =>
      (session.execute(selectById)(1), session.execute(selectById)(2)).parTupled *>
        session.execute(selectAll)(Void)
    }.assertEquals(List("done"))

  test("an argument that cannot be encoded raises EncodeException and sends nothing"):
    val byName = cql"SELECT name FROM users WHERE name = $ascii".query(text)
    withSession(V4)(peer =>
      answer(peer, Request.Query("SELECT name FROM users", defaults()), names("a"))
    ) { session =>
      session.execute(byName)("é").attempt.flatMap { result =>
        IO(assert(result.left.exists(_.isInstanceOf[EncodeException]), result)) *>
          session.execute(selectAll)(Void)
      }
    }.assertEquals(List("a"))

  private val pagedSelectAll = selectAll.withOptions(_.copy(pageSize = Some(2)))

  private def pagedServer(peer: MockPeer, last: Response = names("c")): IO[Unit] =
    answer(
      peer,
      Request.Query("SELECT name FROM users", defaults(pageSize = Some(2))),
      rows(
        Some(List(nameColumn)),
        List(List(Some(utf8("a"))), List(Some(utf8("b")))),
        pagingState = Some(hex"0102")
      )
    ) *>
      answer(
        peer,
        Request.Query(
          "SELECT name FROM users",
          defaults(pageSize = Some(2)).copy(pagingState = Some(hex"0102"))
        ),
        last
      )

  test("stream follows the paging state"):
    withSession(V4)(pagedServer(_))(_.stream(pagedSelectAll)(Void).compile.toList)
      .assertEquals(List("a", "b", "c"))

  test("execute reads all pages"):
    withSession(V4)(pagedServer(_))(_.execute(pagedSelectAll)(Void))
      .assertEquals(List("a", "b", "c"))

  test("page returns one page and where the next starts"):
    withSession(V4)(pagedServer(_)) { session =>
      for
        first  <- session.page(pagedSelectAll)(Void)
        second <- session.page(pagedSelectAll)(Void, first.next)
      yield ((first.rows, first.next), (second.rows, second.next))
    }.assertEquals(((List("a", "b"), Some(PagingState(hex"0102"))), (List("c"), None)))

  test("a row that cannot be decoded raises DecodeException with its index across pages"):
    val bad = rows(Some(List(nameColumn)), List(List(None)))
    withSession(V4)(pagedServer(_, bad))(_.execute(pagedSelectAll)(Void).attempt).map { result =>
      result match
        case Left(DecodeException(statement, row, error)) =>
          assertEquals(statement, "SELECT name FROM users")
          assertEquals(row, 2)
          assertEquals((error.offset, error.length), (0, 1))
        case other => fail(s"expected a DecodeException, got $other")
    }

  test("option and unique count rows"):
    withSession(V4) { peer =>
      val query = Request.Query("SELECT name FROM users", defaults())
      answer(peer, query, names()) *>
        answer(peer, query, names()) *>
        answer(peer, query, names("a")) *>
        answer(peer, query, names("a", "b")) *>
        answer(peer, query, names("a", "b"))
    } { session =>
      for
        none     <- session.option(selectAll)(Void)
        missing  <- session.unique(selectAll)(Void).attempt
        one      <- session.unique(selectAll)(Void)
        tooMany  <- session.option(selectAll)(Void).attempt
        tooMany2 <- session.unique(selectAll)(Void).attempt
      yield
        assertEquals(none, None)
        assertEquals(
          missing,
          Left(UnexpectedRowCount("SELECT name FROM users", "exactly one row", 0))
        )
        assertEquals(one, "a")
        assertEquals(
          tooMany,
          Left(UnexpectedRowCount("SELECT name FROM users", "at most one row", 2))
        )
        assertEquals(
          tooMany2,
          Left(UnexpectedRowCount("SELECT name FROM users", "exactly one row", 2))
        )
    }

  test("a query that gets no rows raises UnexpectedResult"):
    withSession(V4)(peer =>
      answer(peer, Request.Query("SELECT name FROM users", defaults()), void)
    )(_.execute(selectAll)(Void).attempt)
      .assertEquals(Left(UnexpectedResult("SELECT name FROM users", "Void")))

  test("server errors are raised as CassandraError with the statement"):
    withSession(V4)(peer =>
      answer(
        peer,
        Request.Query("SELECT name FROM users", defaults()),
        error(ErrorKind.SyntaxError)
      )
    )(_.execute(selectAll)(Void).attempt).map { result =>
      assert(
        result.left.exists {
          case e: CassandraError =>
            e.kind == ErrorKind.SyntaxError && e.statement.contains("SELECT name FROM users")
          case _ => false
        },
        result
      )
    }

  test("the configured keyspace is used on open; USE changes it and the cache key"):
    val cfg = config(V4).copy(keyspace = Some("shop"))
    withSession(V4, Some(cfg)) { peer =>
      answer(
        peer,
        Request.Query("USE shop", defaults(pageSize = None)),
        Response.Result(ResultBody.SetKeyspace("shop"))
      ) *>
        prepareSelectById(peer, V4, hex"01") *>
        answer(peer, executeById(V4, hex"01", 1), names("a")) *>
        answer(
          peer,
          Request.Query("USE other", defaults(pageSize = None)),
          Response.Result(ResultBody.SetKeyspace("other"))
        ) *>
        prepareSelectById(peer, V4, hex"02") *>
        answer(peer, executeById(V4, hex"02", 1), names("b"))
    } { session =>
      for
        initial <- session.keyspace
        a       <- session.execute(selectById)(1)
        _       <- session.execute(cql"USE other".command)(Void)
        changed <- session.keyspace
        b       <- session.execute(selectById)(1)
      yield (initial, a, changed, b)
    }.assertEquals((Some("shop"), List("a"), Some("other"), List("b")))

  test("a prepared query runs without preparing again"):
    withSession(V4) { peer =>
      prepareSelectById(peer, V4, hex"01") *>
        answer(peer, executeById(V4, hex"01", 3), names("a")) *>
        answer(peer, executeById(V4, hex"01", 4), names("b"))
    } { session =>
      session.prepare(selectById).flatMap(pq => (pq.execute(3), pq.unique(4)).tupled)
    }.assertEquals((List("a"), "b"))

  test("option and unique do not request a second page when the first has two rows"):
    withSession(V4) { peer =>
      answer(
        peer,
        Request.Query("SELECT name FROM users", defaults(pageSize = Some(2))),
        rows(
          Some(List(nameColumn)),
          List(List(Some(utf8("a"))), List(Some(utf8("b")))),
          pagingState = Some(hex"0102")
        )
      ) *> answer(peer, Request.Query("TRUNCATE users", defaults(pageSize = None)), void)
    } { session =>
      session.unique(pagedSelectAll)(Void).attempt.flatMap { result =>
        IO(assert(result.left.exists(_.isInstanceOf[UnexpectedRowCount]), result)) *>
          session.execute(cql"TRUNCATE users".command)(Void)
      }
    }

  // Conditional writes, batches, events.

  private val insertSql = "INSERT INTO users (id, name) VALUES (?, ?)"
  private val insert    = cql"INSERT INTO users (id, name) VALUES ($int, $text)".command
  private val deleteAll = cql"DELETE FROM users WHERE id = 0".command

  private def prepareInsert(peer: MockPeer, id: ByteVector, version: ProtocolVersion = V4) =
    answer(
      peer,
      Request.Prepare(insertSql),
      prepared(id, Option.when(version == V5)(hex"cc"), List(idColumn, nameColumn), Nil)
    )

  private def insertValues(key: Int, name: String): List[Value] =
    List(Value.Present(int32(key)), Value.Present(utf8(name)))

  test("v5: commands do not skip metadata"):
    withSession(V5) { peer =>
      prepareInsert(peer, hex"05", V5) *>
        answer(
          peer,
          Request.Execute(hex"05", Some(hex"cc"), defaults(insertValues(1, "a"), pageSize = None)),
          void
        )
    }(_.execute(insert)((1, "a")))

  private val appliedColumn = column("[applied]", DataType.Boolean)

  private val casSql = "UPDATE users SET name = ? WHERE id = ? IF name = ?"
  private val cas    = cql"UPDATE users SET name = $text WHERE id = $int IF name = $text".command

  private def conditionalServer(peer: MockPeer, version: ProtocolVersion, result: Response) =
    answer(
      peer,
      Request.Prepare(casSql),
      prepared(
        hex"07",
        Option.when(version == V5)(hex"dd"),
        List(nameColumn, idColumn, nameColumn),
        List(appliedColumn)
      )
    ) *>
      answer(
        peer,
        Request.Execute(
          hex"07",
          Option.when(version == V5)(hex"dd"),
          defaults(
            List(
              Value.Present(utf8("b")),
              Value.Present(int32(1)),
              Value.Present(utf8("a"))
            ),
            pageSize = None
          )
        ),
        result
      )

  private def runCas(version: ProtocolVersion, result: Response): IO[Conditional[String]] =
    withSession(version)(conditionalServer(_, version, result))(
      _.executeConditional(cas, text)(("b", 1, "a"))
    )

  test("a conditional write that applied"):
    runCas(V5, rows(Some(List(appliedColumn)), List(List(Some(hex"01")))))
      .assertEquals(Conditional.Applied)

  test("a conditional write that did not apply returns the current values"):
    runCas(
      V5,
      rows(
        Some(List(appliedColumn, nameColumn)),
        List(List(Some(hex"00"), Some(utf8("z")))),
        columnCount = 2
      )
    ).assertEquals(Conditional.NotApplied(Some("z")))

  test("a conditional write on a missing row returns no current values"):
    runCas(V4, rows(Some(List(appliedColumn)), List(List(Some(hex"00")))))
      .assertEquals(Conditional.NotApplied(None))

  test("the current values are typechecked against the decoder"):
    runCas(
      V4,
      rows(
        Some(List(appliedColumn, idColumn)),
        List(List(Some(hex"00"), Some(int32(3)))),
        columnCount = 2
      )
    ).attempt.map(result => assert(result.left.exists(_.isInstanceOf[TypecheckException]), result))

  test("a conditional write without an [applied] result raises UnexpectedResult"):
    runCas(V4, void).attempt.assertEquals(Left(UnexpectedResult(casSql, "Void"))) *>
      runCas(V4, names("a")).attempt.assertEquals(Left(UnexpectedResult(casSql, "Rows")))

  test("a batch prepares commands with markers and sends the others as text"):
    val batch = Batch.logged(insert((1, "a")), deleteAll(Void), insert((2, "b")))
    withSession(V4) { peer =>
      prepareInsert(peer, hex"05") *>
        answer(
          peer,
          Request.Batch(
            BatchType.Logged,
            List(
              BatchQuery(BatchStatement.Prepared(hex"05"), insertValues(1, "a")),
              BatchQuery(BatchStatement.Text("DELETE FROM users WHERE id = 0"), Nil),
              BatchQuery(BatchStatement.Prepared(hex"05"), insertValues(2, "b"))
            ),
            Consistency.LocalOne,
            defaultTimestamp = Some(Timestamp)
          ),
          void
        )
    }(_.execute(batch))

  test("batch types and options"):
    val unlogged = Batch
      .unlogged(deleteAll(Void))
      .withOptions(
        _.copy(
          consistency = Some(Consistency.Quorum),
          serialConsistency = Some(Consistency.LocalSerial)
        )
      )
    val counter = Batch.counter(cql"UPDATE hits SET n = n + 1 WHERE id = 0".command(Void))
    withSession(V4) { peer =>
      answer(
        peer,
        Request.Batch(
          BatchType.Unlogged,
          List(BatchQuery(BatchStatement.Text("DELETE FROM users WHERE id = 0"), Nil)),
          Consistency.Quorum,
          serialConsistency = Some(Consistency.LocalSerial),
          defaultTimestamp = Some(Timestamp)
        ),
        void
      ) *>
        answer(
          peer,
          Request.Batch(
            BatchType.Counter,
            List(BatchQuery(BatchStatement.Text("UPDATE hits SET n = n + 1 WHERE id = 0"), Nil)),
            Consistency.LocalOne,
            defaultTimestamp = Some(Timestamp)
          ),
          void
        )
    }(session => session.execute(unlogged) *> session.execute(counter))

  test("a batch retries once after Unprepared with the statements prepared again"):
    val batch                   = Batch.logged(insert((1, "a")))
    def request(id: ByteVector) = Request.Batch(
      BatchType.Logged,
      List(BatchQuery(BatchStatement.Prepared(id), insertValues(1, "a"))),
      Consistency.LocalOne,
      defaultTimestamp = Some(Timestamp)
    )
    withSession(V4) { peer =>
      prepareInsert(peer, hex"05") *>
        answer(peer, request(hex"05"), error(ErrorKind.Unprepared(hex"05"))) *>
        prepareInsert(peer, hex"06") *>
        answer(peer, request(hex"06"), void)
    }(_.execute(batch))

  test("a batch prepares a repeated statement once, and all its statements after Unprepared"):
    val select = cql"UPDATE users SET name = 'x' WHERE id = $int".command
    val sql    = "UPDATE users SET name = 'x' WHERE id = ?"
    val batch  = Batch.logged(insert((1, "a")), select(7), insert((2, "b")))
    def request(first: ByteVector, second: ByteVector) = Request.Batch(
      BatchType.Logged,
      List(
        BatchQuery(BatchStatement.Prepared(first), insertValues(1, "a")),
        BatchQuery(BatchStatement.Prepared(second), List(Value.Present(int32(7)))),
        BatchQuery(BatchStatement.Prepared(first), insertValues(2, "b"))
      ),
      Consistency.LocalOne,
      defaultTimestamp = Some(Timestamp)
    )
    def prepareUpdate(peer: MockPeer, id: ByteVector) =
      answer(peer, Request.Prepare(sql), prepared(id, None, List(idColumn), Nil))
    withSession(V4) { peer =>
      prepareInsert(peer, hex"05") *>
        prepareUpdate(peer, hex"07") *>
        answer(peer, request(hex"05", hex"07"), error(ErrorKind.Unprepared(hex"05"))) *>
        prepareInsert(peer, hex"06") *>
        prepareUpdate(peer, hex"08") *>
        answer(peer, request(hex"06", hex"08"), void)
    }(_.execute(batch))

  /** Prepares [[selectById]] in keyspace `ks`, moves the session to `other`, and has the server
    * forget the statement; `again` answers what follows.
    */
  private def forgottenAfterUse(version: ProtocolVersion)(again: MockPeer => IO[Unit]) =
    val use = "USE other"
    withSession(version, Some(config(version).copy(keyspace = Some("ks")))) { peer =>
      answer(
        peer,
        Request.Query("USE ks", defaults(pageSize = None)),
        Response.Result(ResultBody.SetKeyspace("ks"))
      ) *>
        prepareSelectById(peer, version, hex"01") *>
        answer(
          peer,
          Request.Query(use, defaults(pageSize = None)),
          Response.Result(ResultBody.SetKeyspace("other"))
        ) *>
        answer(peer, executeById(version, hex"01", 1), error(ErrorKind.Unprepared(hex"01"))) *>
        again(peer)
    } { session =>
      session.prepare(selectById).flatMap { query =>
        session.execute(cql"USE other".command)(Void) *> query.execute(1).attempt
      }
    }

  private def preparedIn(keyspace: String, version: ProtocolVersion): Response =
    prepared(
      hex"02",
      Option.when(version == V5)(hex"aa"),
      List(idColumn.copy(keyspace = keyspace)),
      List(nameColumn.copy(keyspace = keyspace))
    )

  test("v5: a statement is prepared again in its own keyspace after the session left it"):
    forgottenAfterUse(V5) { peer =>
      answer(peer, Request.Prepare(selectByIdSql, Some("ks")), preparedIn("ks", V5)) *>
        answer(peer, executeById(V5, hex"02", 1), namesWithoutMetadata("a"))
    }.assertEquals(Right(List("a")))

  test("v4: a statement that would move to another keyspace fails instead"):
    forgottenAfterUse(V4) { peer =>
      answer(peer, Request.Prepare(selectByIdSql), preparedIn("other", V4))
    }.assertEquals(Left(KeyspaceChanged(selectByIdSql, Some("ks"), Some("other"))))

  test("v4: a statement that stays in its keyspace is prepared again after the session left it"):
    forgottenAfterUse(V4) { peer =>
      answer(peer, Request.Prepare(selectByIdSql), preparedIn("ks", V4)) *>
        answer(peer, executeById(V4, hex"02", 1), names("a"))
    }.assertEquals(Right(List("a")))

  test("a batch whose command does not typecheck sends no BATCH"):
    val wrong = cql"INSERT INTO users (id, name) VALUES ($bigint, $text)".command
    withSession(V4) { peer =>
      prepareInsert(peer, hex"05") *>
        answer(peer, Request.Query("TRUNCATE users", defaults(pageSize = None)), void)
    } { session =>
      session.execute(Batch.logged(wrong((1L, "a")))).attempt.flatMap { result =>
        IO(assert(result.left.exists(_.isInstanceOf[TypecheckException]), result)) *>
          session.execute(cql"TRUNCATE users".command)(Void)
      }
    }

  test("a conditional batch reports whether it applied"):
    val batch   = Batch.logged(deleteAll(Void))
    val request = Request.Batch(
      BatchType.Logged,
      List(BatchQuery(BatchStatement.Text("DELETE FROM users WHERE id = 0"), Nil)),
      Consistency.LocalOne,
      defaultTimestamp = Some(Timestamp)
    )
    withSession(V4) { peer =>
      answer(peer, request, rows(Some(List(appliedColumn)), List(List(Some(hex"01"))))) *>
        answer(
          peer,
          request,
          rows(
            Some(List(appliedColumn, idColumn)),
            List(List(Some(hex"00"), Some(int32(0)))),
            columnCount = 2
          )
        )
    }(session => (session.executeConditional(batch), session.executeConditional(batch)).tupled)
      .assertEquals((true, false))

  test("Batch helpers"):
    val a = Batch.logged(insert((1, "a")))
    val b = Batch.unlogged(deleteAll(Void))
    assertEquals((a ++ b).batchType, BatchType.Logged)
    assertEquals((a ++ b).commands.map(_.command.sql), List(insertSql, deleteAll.sql))
    assertEquals((a :+ deleteAll(Void)).commands.size, 2)
    assertEquals(
      (a ++ b).describe,
      s"BATCH of 2 statements: $insertSql; DELETE FROM users WHERE id = 0"
    )

  private val schemaEvent = EventBody.SchemaChanged(
    SchemaChange(ChangeType.Created, SchemaTarget.Table("ks", "users"))
  )

  test("events registers its types and emits only those"):
    withSession(V4) { peer =>
      answer(peer, Request.Register(List(EventType.SchemaChange)), Response.Ready) *>
        peer.sendEvent(
          EventBody.StatusChange(
            StatusChangeType.Up,
            SocketAddress[IpAddress](ip"10.0.0.1", port"9042")
          ),
          V4
        ) *>
        peer.sendEvent(schemaEvent, V4)
    }(_.events(Set(EventType.SchemaChange)).take(1).compile.toList)
      .assertEquals(List(schemaEvent))
