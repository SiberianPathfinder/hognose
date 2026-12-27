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
import scodec.bits.*
import hognose.cql.CqlValue as V
import hognose.core.{CassandraError, ConnectionConfig}
import hognose.core.testkit.{MockPeer, MockServer}
import hognose.protocol.{Consistency, ProtocolVersion}
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.message.*
import hognose.protocol.types.DataType

import scala.concurrent.duration.*

/** The requests [[Session.run]] sends and how it reads every kind of result, against a scripted
  * [[MockServer]]. Do not edit to make an implementation pass: if an expectation here disagrees
  * with the code, the code is wrong.
  */
class SessionRunGoldenSuite extends munit.CatsEffectSuite:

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

  private def withSession[A](version: ProtocolVersion)(
      server: MockPeer => IO[Unit]
  )(client: Session[IO] => IO[A]): IO[A] =
    MockServer.resource
      .use { srv =>
        val serverSide =
          srv.nextPeer().flatMap(peer => peer.handshake(List(version)) *> server(peer))
        val clientSide = Session.single[IO](srv.address, config(version)).use(client)
        (serverSide, clientSide).parTupled.map(_._2)
      }
      .timeout(30.seconds)

  private def defaults(pageSize: Option[Int] = Some(5000)): QueryParameters =
    QueryParameters(
      consistency = Consistency.LocalOne,
      values = QueryValues.Positional(Nil),
      skipMetadata = false,
      pageSize = pageSize,
      defaultTimestamp = Some(Timestamp)
    )

  private def answer(peer: MockPeer, expected: Request, response: Response): IO[Unit] =
    peer.nextRequest().flatMap { received =>
      IO(assertEquals(received.request, expected)) *> peer.respond(received, response)
    }

  private val idColumn   = ColumnSpec("ks", "users", "id", DataType.Int)
  private val nameColumn = ColumnSpec("ks", "users", "name", DataType.Varchar)
  private val tagsColumn = ColumnSpec("ks", "users", "tags", DataType.Set(DataType.Varchar))

  private def rows(
      columns: Option[List[ColumnSpec]],
      cells: List[List[Option[ByteVector]]],
      pagingState: Option[ByteVector] = None
  ): Response =
    Response.Result(
      ResultBody.Rows(
        RowsMetadata(columns.fold(1)(_.size), pagingState, columns),
        cells.map(_.toVector).toVector
      )
    )

  private def int32(n: Int): ByteVector   = ByteVector.fromInt(n)
  private def utf8(s: String): ByteVector = ByteVector(s.getBytes("UTF-8"))

  private val select = "SELECT id, name, tags FROM users"

  private val usersPage = rows(
    Some(List(idColumn, nameColumn, tagsColumn)),
    List(
      List(Some(int32(1)), Some(utf8("ada")), Some(hex"00000001" ++ hex"00000001" ++ utf8("a"))),
      List(Some(int32(2)), None, None)
    )
  )

  for version <- List(V4, V5) do
    test(s"a statement runs as a QUERY with the defaults and its rows are decoded ($version)"):
      withSession(version)(peer => answer(peer, Request.Query(select, defaults()), usersPage)) {
        _.run(select)
      }.map {
        case Outcome.Rows(columns, cells, next, _) =>
          assertEquals(columns, List(idColumn, nameColumn, tagsColumn))
          assertEquals(
            cells,
            Vector(
              Vector(Some(V.Int(1)), Some(V.Text("ada")), Some(V.Set(List(V.Text("a"))))),
              Vector(Some(V.Int(2)), None, None)
            )
          )
          assertEquals(next, None)
        case other => fail(s"expected Rows, got $other")
      }

  test("the same statement run twice is two QUERYs: nothing is prepared"):
    withSession(V4)(peer =>
      answer(peer, Request.Query(select, defaults()), usersPage) *>
        answer(peer, Request.Query(select, defaults()), usersPage)
    )(session => session.run(select) *> session.run(select)).map(_ => ())

  test("options override the defaults, and a page starts where `from` says"):
    val options = StatementOptions(consistency = Some(Consistency.Quorum), pageSize = Some(1))
    withSession(V4) { peer =>
      answer(
        peer,
        Request.Query(
          select,
          defaults(pageSize = Some(1)).copy(
            consistency = Consistency.Quorum,
            pagingState = Some(hex"0a")
          )
        ),
        rows(Some(List(idColumn)), List(List(Some(int32(2)))), pagingState = Some(hex"0b"))
      )
    }(_.run(select, options, Some(PagingState(hex"0a")))).map {
      case Outcome.Rows(_, cells, next, _) =>
        assertEquals(cells, Vector(Vector(Some(V.Int(2)))))
        assertEquals(next, Some(PagingState(hex"0b")))
      case other => fail(s"expected Rows, got $other")
    }

  test("a cell that does not decode is Raw; the rest of the page is read"):
    withSession(V4)(peer =>
      answer(
        peer,
        Request.Query("SELECT id FROM users", defaults()),
        rows(Some(List(idColumn)), List(List(Some(hex"0001")), List(Some(int32(3)))))
      )
    )(_.run("SELECT id FROM users")).map {
      case Outcome.Rows(_, cells, _, _) =>
        assert(
          cells.head.head match
            case Some(V.Raw(DataType.Int, b, Some(_))) => b == hex"0001"
            case _                                     => false
          ,
          cells
        )
        assertEquals(cells(1), Vector(Some(V.Int(3))))
      case other => fail(s"expected Rows, got $other")
    }

  test("an empty result is Rows without rows"):
    withSession(V4)(peer =>
      answer(peer, Request.Query(select, defaults()), rows(Some(List(idColumn)), Nil))
    )(_.run(select)).map {
      case Outcome.Rows(columns, cells, None, _) =>
        assertEquals(columns, List(idColumn))
        assertEquals(cells, Vector.empty)
      case other => fail(s"expected an empty last page, got $other")
    }

  test("a Void result is Done"):
    withSession(V4)(peer =>
      answer(
        peer,
        Request.Query("TRUNCATE users", defaults()),
        Response.Result(ResultBody.Void)
      )
    )(_.run("TRUNCATE users")).map {
      case Outcome.Done(_) => ()
      case other           => fail(s"expected Done, got $other")
    }

  test("USE sets the session's keyspace"):
    withSession(V4)(peer =>
      answer(
        peer,
        Request.Query("USE shop", defaults()),
        Response.Result(ResultBody.SetKeyspace("shop"))
      )
    )(session => (session.run("USE shop"), session.keyspace).tupled).map {
      case (Outcome.KeyspaceSet("shop", _), Some("shop")) => ()
      case other => fail(s"expected the keyspace set to shop, got $other")
    }

  test("DDL is SchemaChanged with the change"):
    val change = SchemaChange(ChangeType.Created, SchemaTarget.Table("shop", "orders"))
    withSession(V4)(peer =>
      answer(
        peer,
        Request.Query("CREATE TABLE orders (id int PRIMARY KEY)", defaults()),
        Response.Result(ResultBody.SchemaChanged(change))
      )
    )(_.run("CREATE TABLE orders (id int PRIMARY KEY)")).map {
      case Outcome.SchemaChanged(`change`, _) => ()
      case other                              => fail(s"expected SchemaChanged, got $other")
    }

  test("Rows without metadata are an unexpected result"):
    withSession(V4)(peer =>
      answer(peer, Request.Query(select, defaults()), rows(None, List(List(Some(int32(1))))))
    )(_.run(select).attempt).map {
      case Left(UnexpectedResult(`select`, _)) => ()
      case other                               => fail(s"expected UnexpectedResult, got $other")
    }

  test("server errors are raised as CassandraError with the statement"):
    withSession(V4)(peer =>
      answer(
        peer,
        Request.Query("SELEC 1", defaults()),
        Response.Error(ErrorBody(ErrorKind.SyntaxError, "line 1:0 no viable alternative"))
      )
    )(_.run("SELEC 1").attempt).map {
      case Left(e: CassandraError) =>
        assertEquals(e.kind, ErrorKind.SyntaxError)
        assertEquals(e.statement, Some("SELEC 1"))
      case other => fail(s"expected CassandraError, got $other")
    }
