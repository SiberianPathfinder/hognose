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

package hognose.cql.it

import cats.effect.IO
import cats.syntax.all.*
import com.comcast.ip4s.*
import munit.Location
import scodec.bits.*
import cats.effect.Resource
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.sdk.metrics.data.MetricPoints
import org.typelevel.otel4s.sdk.testkit.metrics.MetricsTestkit
import org.typelevel.otel4s.sdk.testkit.trace.TracesTestkit
import org.typelevel.otel4s.trace.StatusCode
import hognose.core.{CassandraError, Compression, ConnectionConfig}
import hognose.cql.*
import hognose.cql.CqlValue as V
import hognose.cql.codec.all.*
import hognose.protocol.ProtocolVersion
import hognose.protocol.it.CassandraSuite
import hognose.protocol.message.{ChangeType, ErrorKind, EventBody, EventType, SchemaChange}
import hognose.protocol.message.SchemaTarget
import hognose.protocol.types.{CqlDuration, DataType}

import java.time.{Instant, LocalDate, LocalTime}
import java.util.UUID
import scala.concurrent.duration.*

/** End-to-end scenarios of the cql `Session`, run against one Cassandra version.
  *
  * Every scenario runs three times: with the negotiated protocol version (v5 on Cassandra 4.1 and
  * 5.0), with v4 pinned, and negotiated with lz4 compression. Each test creates its own keyspace,
  * named after the test and the mode, and opens a session in it, so the tests do not depend on each
  * other.
  *
  * @param image
  *   the Docker image, e.g. `cassandra:4.1`.
  * @param version
  *   the Cassandra version, e.g. `4.1`.
  */
abstract class SessionScenarios(image: String, version: String)
    extends CassandraSuite(image, version):

  private final case class Mode(
      key: String,
      protocol: Option[ProtocolVersion],
      compression: Option[Compression] = None
  )

  private val Modes: List[Mode] =
    List(
      Mode("negotiated", None),
      Mode("v4", Some(ProtocolVersion.V4)),
      Mode("lz4", None, Some(Compression.lz4))
    )

  private val Bound: FiniteDuration = 90.seconds

  private def config(mode: Mode, keyspace: Option[String]): SessionConfig[IO] =
    SessionConfig[IO](
      connection =
        ConnectionConfig[IO](protocolVersion = mode.protocol, compression = mode.compression),
      keyspace = keyspace
    )

  private def ddl(session: Session[IO], text: String): IO[Unit] =
    session.execute(Fragment.const(text).command)(Void).void

  /** Registers `body` once per mode with a session in a fresh keyspace `<name>_<mode>`. */
  private def scenario(name: String, keyspace: String)(body: Session[IO] => IO[Unit])(using
      Location
  ): Unit =
    Modes.foreach { mode =>
      val ks = s"${keyspace}_${mode.key}"
      test(s"[$version ${mode.key}] $name") {
        val run =
          for
            a <- address
            _ <- Session
              .single[IO](a, config(mode, None))
              .use(
                ddl(
                  _,
                  s"CREATE KEYSPACE $ks WITH replication = " +
                    "{'class': 'SimpleStrategy', 'replication_factor': 1}"
                )
              )
            _ <- Session.single[IO](a, config(mode, Some(ks))).use(body)
          yield ()
        run.timeout(Bound)
      }
    }

  private def expectFailure[E <: Throwable](io: IO[?])(using
      ct: scala.reflect.ClassTag[E],
      loc: Location
  ): IO[E] =
    io.attempt.flatMap {
      case Left(ct(e)) => IO.pure(e)
      case other       => IO(fail(s"expected ${ct.runtimeClass.getSimpleName}, got $other"))
    }

  // ---- all types ---------------------------------------------------------------------------

  final case class Address(street: String, zip: Option[Int])

  final case class AllTypes(
      id: Int,
      a: String,
      t: String,
      b: ByteVector,
      bo: Boolean,
      ti: Byte,
      si: Short,
      bi: Long,
      f: Float,
      d: Double,
      vi: BigInt,
      de: BigDecimal,
      u: UUID,
      tu: UUID,
      ip: IpAddress,
      ts: Instant,
      dt: LocalDate,
      tm: LocalTime,
      du: CqlDuration,
      l: List[Int],
      s: Set[String],
      m: Map[String, Long],
      tp: (Int, Option[String]),
      ad: Address,
      nl: List[List[Int]],
      nothing: Option[String]
  )

  private def addressCodec(ks: String): ValueCodec[Address] =
    udt(ks, "address")(field("street", text) *: field("zip", int.opt)).to[Address]

  private def allTypesCodec(ks: String): Codec[AllTypes] =
    (int *: ascii *: text *: blob *: boolean *: tinyint *: smallint *: bigint *: float *: double *:
      varint *: decimal *: uuid *: timeuuid *: inet *: timestamp *: date *: time *: duration *:
      list(int) *: set(text) *: map(text, bigint) *: tuple(int *: text.opt) *: addressCodec(ks) *:
      list(list(int)) *: text.opt).to[AllTypes]

  private val allColumns =
    "id, a, t, b, bo, ti, si, bi, f, d, vi, de, u, tu, ip, ts, dt, tm, du, l, s, m, tp, ad, nl, nothing"

  private val sample = AllTypes(
    id = 1,
    a = "ascii",
    t = "tëxt",
    b = hex"cafebabe",
    bo = true,
    ti = -8,
    si = 1234,
    bi = Long.MaxValue,
    f = 1.5f,
    d = -2.25,
    vi = BigInt("123456789012345678901234567890"),
    de = BigDecimal("-12345.6789"),
    u = UUID.fromString("0f8b2c1e-4b4a-4a4e-9a7e-1d2c3b4a5f60"),
    tu = UUID.fromString("e8a6b5a0-5c3b-11ee-8c99-0242ac120002"),
    ip = ip"10.1.2.3",
    ts = Instant.ofEpochMilli(1700000000123L),
    dt = LocalDate.of(1969, 7, 20),
    tm = LocalTime.of(23, 59, 59, 999999999),
    du = CqlDuration(1, 2, 3000000000L),
    l = List(3, 1, 2),
    s = Set("x", "y"),
    m = Map("k" -> 7L),
    tp = (5, None),
    ad = Address("Main", Some(12345)),
    nl = List(List(1, 2), Nil),
    nothing = None
  )

  scenario("every CQL type round-trips through a prepared INSERT and SELECT", "types") { session =>
    for
      ks <- session.keyspace.map(_.getOrElse(""))
      _  <- ddl(session, "CREATE TYPE address (street text, zip int)")
      _  <- ddl(
        session,
        """CREATE TABLE all_types (id int PRIMARY KEY, a ascii, t text, b blob, bo boolean,
            |ti tinyint, si smallint, bi bigint, f float, d double, vi varint, de decimal, u uuid,
            |tu timeuuid, ip inet, ts timestamp, dt date, tm time, du duration, l list<int>,
            |s set<text>, m map<text, bigint>, tp tuple<int, text>, ad frozen<address>,
            |nl list<frozen<list<int>>>, nothing text)""".stripMargin
      )
      codec = allTypesCodec(ks)
      _ <- session.execute(
        cql"INSERT INTO all_types (#$allColumns) VALUES ($codec)".command
      )(sample)
      back <- session.unique(
        cql"SELECT #$allColumns FROM all_types WHERE id = $int".query(codec)
      )(1)
    yield assertEquals(back, sample)
  }

  if version == "5.0" then
    scenario("vector<float, 3> round-trips", "vectors") { session =>
      for
        _ <- ddl(session, "CREATE TABLE vecs (id int PRIMARY KEY, v vector<float, 3>)")
        _ <- session.execute(
          cql"INSERT INTO vecs (id, v) VALUES ($int, ${vector(float, 3)})".command
        )(
          (1, List(0.5f, -1.0f, 2.0f))
        )
        back <- session.unique(cql"SELECT v FROM vecs WHERE id = $int".query(vector(float, 3)))(1)
      yield assertEquals(back, List(0.5f, -1.0f, 2.0f))
    }

  // ---- reading -------------------------------------------------------------------------------

  private val createUsers = "CREATE TABLE users (id int PRIMARY KEY, name text)"

  private val insertUser = cql"INSERT INTO users (id, name) VALUES ($int, $text)".command

  private def users(session: Session[IO], count: Int): IO[Unit] =
    ddl(session, createUsers) *>
      (1 to count).toList.traverse_(n => session.execute(insertUser)((n, s"user$n")))

  scenario("option, unique, execute and a statement without markers", "reading") { session =>
    val byId = cql"SELECT name FROM users WHERE id = $int".query(text)
    for
      _       <- users(session, 3)
      one     <- session.unique(byId)(2)
      missing <- session.option(byId)(42)
      all     <- session.execute(cql"SELECT id FROM users".query(int))(Void)
      many    <- expectFailure[UnexpectedRowCount](
        session.option(cql"SELECT id FROM users".query(int))(Void)
      )
    yield
      assertEquals(one, "user2")
      assertEquals(missing, None)
      assertEquals(all.sorted, List(1, 2, 3))
      assertEquals(many.actual, 2)
  }

  scenario("paging: stream, page and a paging state through base64", "paging") { session =>
    val rows =
      cql"SELECT c FROM events WHERE p = $int".query(int).withOptions(_.copy(pageSize = Some(10)))
    val insert = cql"INSERT INTO events (p, c) VALUES ($int, $int)".command
    for
      _      <- ddl(session, "CREATE TABLE events (p int, c int, PRIMARY KEY (p, c))")
      _      <- (0 until 25).toList.traverse_(c => session.execute(insert)((1, c)))
      stream <- session.stream(rows)(1).compile.toList
      first  <- session.page(rows)(1)
      state = first.next.map(_.toBase64).flatMap(PagingState.fromBase64)
      second <- session.page(rows)(1, state)
      rest   <- session.page(rows)(1, second.next)
      all    <- session.execute(rows)(1)
    yield
      assertEquals(stream, (0 until 25).toList)
      assertEquals(first.rows, (0 until 10).toList)
      assertEquals(second.rows, (10 until 20).toList)
      assertEquals(rest.rows, (20 until 25).toList)
      assertEquals(rest.next, None)
      assertEquals(all, (0 until 25).toList)
  }

  // ---- typecheck -----------------------------------------------------------------------------

  scenario("prepare rejects codecs that do not fit the table", "typecheck") { session =>
    for
      _     <- ddl(session, createUsers)
      wrong <- expectFailure[TypecheckException](
        session.execute(cql"SELECT name FROM users WHERE id = $bigint".query(text))(1L)
      )
      result <- expectFailure[TypecheckException](
        session.execute(cql"SELECT name FROM users WHERE id = $int".query(int))(1)
      )
    yield
      assert(wrong.getMessage.contains("codec bigint  server int"), wrong.getMessage)
      assert(result.getMessage.contains("server text"), result.getMessage)
  }

  scenario("ALTER TABLE under a cached prepared query", "alter") { session =>
    val star  = cql"SELECT * FROM users WHERE id = $int".query(int *: text)
    val named = cql"SELECT id, name FROM users WHERE id = $int".query(int *: text)
    for
      _       <- users(session, 1)
      before  <- (session.unique(star)(1), session.unique(named)(1)).tupled
      _       <- ddl(session, "ALTER TABLE users ADD email text")
      after   <- session.unique(named)(1)
      changed <- expectFailure[TypecheckException](session.unique(star)(1))
    yield
      assertEquals(before, ((1, "user1"), (1, "user1")))
      assertEquals(after, (1, "user1"))
      assert(changed.getMessage.contains("email"), changed.getMessage)
  }

  scenario("a UDT codec keeps working after ALTER TYPE ADD", "udt") { session =>
    for
      ks <- session.keyspace.map(_.getOrElse(""))
      _  <- ddl(session, "CREATE TYPE address (street text, zip int)")
      _  <- ddl(session, "CREATE TABLE homes (id int PRIMARY KEY, ad frozen<address>)")
      codec  = addressCodec(ks)
      insert = cql"INSERT INTO homes (id, ad) VALUES ($int, $codec)".command
      select = cql"SELECT ad FROM homes WHERE id = $int".query(codec)
      _    <- session.execute(insert)((1, Address("Main", Some(1))))
      _    <- ddl(session, "ALTER TYPE address ADD city text")
      _    <- session.execute(insert)((2, Address("Side", None)))
      one  <- session.unique(select)(1)
      two  <- session.unique(select)(2)
      city <- session.unique(cql"SELECT ad.city FROM homes WHERE id = $int".query(text.opt))(2)
    yield
      assertEquals(one, Address("Main", Some(1)))
      assertEquals(two, Address("Side", None))
      assertEquals(city, None)
  }

  // ---- writes ------------------------------------------------------------------------------

  scenario("unset leaves a column as it is, null deletes it", "unset") { session =>
    val update = cql"UPDATE users SET name = ${text.settable} WHERE id = $int".command
    val name   = cql"SELECT name FROM users WHERE id = $int".query(text.opt)
    for
      _    <- users(session, 1)
      _    <- session.execute(update)((Settable.Unset, 1))
      kept <- session.unique(name)(1)
      _    <- session.execute(update)((Settable.Null, 1))
      gone <- session.unique(name)(1)
    yield
      assertEquals(kept, Some("user1"))
      assertEquals(gone, None)
  }

  scenario("conditional writes report whether they applied", "lwt") { session =>
    val insertIfAbsent =
      cql"INSERT INTO users (id, name) VALUES ($int, $text) IF NOT EXISTS".command
    val rename = cql"UPDATE users SET name = $text WHERE id = $int IF name = $text".command
    val touch  = cql"UPDATE users SET name = $text WHERE id = $int IF EXISTS".command
    for
      _       <- ddl(session, createUsers)
      first   <- session.executeConditional(insertIfAbsent, int *: text)((1, "a"))
      second  <- session.executeConditional(insertIfAbsent, int *: text)((1, "b"))
      renamed <- session.executeConditional(rename, text)(("c", 1, "a"))
      stale   <- session.executeConditional(rename, text)(("d", 1, "a"))
      missing <- session.executeConditional(touch, Void.codec)(("e", 2))
    yield
      assertEquals(first, Conditional.Applied)
      assertEquals(second, Conditional.NotApplied(Some((1, "a"))))
      assertEquals(renamed, Conditional.Applied)
      assertEquals(stale, Conditional.NotApplied(Some("c")))
      assertEquals(missing, Conditional.NotApplied(None))
  }

  scenario("batches of prepared and text statements", "batch") { session =>
    val deleteOne = cql"DELETE FROM users WHERE id = 1".command
    val counters  = cql"UPDATE hits SET n = n + $counter WHERE id = $int".command
    val ifAbsent  = cql"INSERT INTO users (id, name) VALUES ($int, $text) IF NOT EXISTS".command
    for
      _ <- ddl(session, createUsers)
      _ <- ddl(session, "CREATE TABLE hits (id int PRIMARY KEY, n counter)")
      _ <- session.execute(insertUser)((1, "old"))
      _ <- session.execute(
        Batch.logged(deleteOne(Void), insertUser((2, "b")), insertUser((3, "c")))
      )
      ids        <- session.execute(cql"SELECT id FROM users".query(int))(Void)
      _          <- session.execute(Batch.counter(counters((2L, 1)), counters((3L, 1))))
      n          <- session.unique(cql"SELECT n FROM hits WHERE id = $int".query(counter))(1)
      applied    <- session.executeConditional(Batch.logged(ifAbsent((4, "d"))))
      notApplied <- session.executeConditional(Batch.logged(ifAbsent((4, "e"))))
    yield
      assertEquals(ids.sorted, List(2, 3))
      assertEquals(n, 5L)
      assertEquals(applied, true)
      assertEquals(notApplied, false)
  }

  // ---- session -------------------------------------------------------------------------------

  scenario("the session keyspace, USE, and server errors", "keyspace") { session =>
    for
      ks     <- session.keyspace
      _      <- ddl(session, createUsers)
      _      <- ddl(session, "USE system")
      inSys  <- session.keyspace
      local  <- session.unique(cql"SELECT key FROM local".query(text))(Void)
      syntax <- expectFailure[CassandraError](ddl(session, "SELEKT nonsense"))
    yield
      assert(ks.exists(_.startsWith("keyspace_")), ks)
      assertEquals(inSys, Some("system"))
      assertEquals(local, "local")
      assertEquals(syntax.kind, ErrorKind.SyntaxError)
      assertEquals(syntax.statement, Some("SELEKT nonsense"))
  }

  // ---- tracing -------------------------------------------------------------------------------

  scenario("a traced query reports its tracing id, and the trace reads back", "tracing") {
    session =>
      val traced = cql"SELECT key FROM system.local"
        .query(text)
        .withOptions(_.copy(tracing = Some(true)))
      for
        page  <- session.page(traced)(Void)
        id    <- IO.fromOption(page.info.tracingId)(new AssertionError("no tracing id"))
        trace <- QueryTrace.fetch(session, id, attempts = 50, interval = 200.millis)
        plain <- session.page(cql"SELECT key FROM system.local".query(text))(Void)
      yield
        assertEquals(page.rows, List("local"))
        assertEquals(trace.id, id)
        assert(trace.request.nonEmpty, trace)
        assert(trace.parameters.get("query").exists(_.contains("system.local")), trace.parameters)
        assert(trace.events.nonEmpty, "a trace has events")
        assert(trace.duration > Duration.Zero, trace.duration)
        assertEquals(plain.info.tracingId, None)
  }

  scenario("schema change events", "events") { session =>
    for
      ks    <- session.keyspace.map(_.getOrElse(""))
      fiber <- session.events(Set(EventType.SchemaChange)).take(1).compile.lastOrError.start
      _     <- IO.sleep(2.seconds)
      _     <- ddl(session, createUsers)
      event <- fiber.joinWithNever
    yield assertEquals(
      event,
      EventBody.SchemaChanged(SchemaChange(ChangeType.Created, SchemaTarget.Table(ks, "users")))
    )
  }

  // ---- telemetry -----------------------------------------------------------------------------

  // ---- untyped: Session.run -----------------------------------------------------------------

  /** `sample` as [[Session.run]] reads it, in the order of `allColumns`. */
  private val sampleCells: Vector[Option[CqlValue]] = Vector(
    Some(V.Int(1)),
    Some(V.Text("ascii")),
    Some(V.Text("tëxt")),
    Some(V.Blob(hex"cafebabe")),
    Some(V.Boolean(true)),
    Some(V.Tinyint(-8)),
    Some(V.Smallint(1234)),
    Some(V.Bigint(Long.MaxValue)),
    Some(V.Float(1.5f)),
    Some(V.Double(-2.25)),
    Some(V.Varint(sample.vi)),
    Some(V.Decimal(sample.de)),
    Some(V.Uuid(sample.u)),
    Some(V.Timeuuid(sample.tu)),
    Some(V.Inet(sample.ip)),
    Some(V.Timestamp(sample.ts)),
    Some(V.Date(sample.dt)),
    Some(V.Time(sample.tm)),
    Some(V.Duration(sample.du)),
    Some(V.List(List(V.Int(3), V.Int(1), V.Int(2)))),
    Some(V.Set(List(V.Text("x"), V.Text("y")))),
    Some(V.Map(List(V.Text("k") -> V.Bigint(7L)))),
    Some(V.Tuple(List(Some(V.Int(5)), None))),
    Some(V.Udt(List("street" -> Some(V.Text("Main")), "zip" -> Some(V.Int(12345))))),
    Some(V.List(List(V.List(List(V.Int(1), V.Int(2))), V.List(Nil)))),
    None
  )

  private def rowsOf(outcome: Outcome)(using Location): IO[Outcome.Rows] = outcome match
    case rows: Outcome.Rows => IO.pure(rows)
    case other              => IO(fail(s"expected Rows, got $other"))

  scenario("run reads every CQL type, and its literals write them back", "run_types") { session =>
    for
      ks <- session.keyspace.map(_.getOrElse(""))
      _  <- ddl(session, "CREATE TYPE address (street text, zip int)")
      _  <- ddl(
        session,
        """CREATE TABLE all_types (id int PRIMARY KEY, a ascii, t text, b blob, bo boolean,
            |ti tinyint, si smallint, bi bigint, f float, d double, vi varint, de decimal, u uuid,
            |tu timeuuid, ip inet, ts timestamp, dt date, tm time, du duration, l list<int>,
            |s set<text>, m map<text, bigint>, tp tuple<int, text>, ad frozen<address>,
            |nl list<frozen<list<int>>>, nothing text)""".stripMargin
      )
      codec = allTypesCodec(ks)
      _ <- session.execute(cql"INSERT INTO all_types (#$allColumns) VALUES ($codec)".command)(
        sample
      )
      read <- session.run(s"SELECT $allColumns FROM all_types WHERE id = 1").flatMap(rowsOf)
      literals = read.rows.head.updated(0, Some(V.Int(2))).map(_.fold("null")(_.toCql))
      _ <- session.run(s"INSERT INTO all_types ($allColumns) VALUES (${literals.mkString(", ")})")
      written <- session.unique(
        cql"SELECT #$allColumns FROM all_types WHERE id = $int".query(codec)
      )(2)
      bound <- session.unique(
        cql"SELECT t FROM all_types WHERE id = ${CqlValue.codec(DataType.Int)}".query(text)
      )(V.Int(1))
    yield
      assertEquals(read.columns.map(_.name), allColumns.split(", ").toList)
      assertEquals(read.rows, Vector(sampleCells))
      assertEquals(read.next, None)
      assertEquals(written, sample.copy(id = 2))
      assertEquals(bound, "tëxt")
  }

  if version == "5.0" then
    scenario("run reads a vector", "run_vectors") { session =>
      for
        _    <- ddl(session, "CREATE TABLE vecs (id int PRIMARY KEY, v vector<float, 3>)")
        _    <- session.run("INSERT INTO vecs (id, v) VALUES (1, [0.5, -1.0, 2.0])")
        read <- session.run("SELECT v FROM vecs WHERE id = 1").flatMap(rowsOf)
      yield assertEquals(
        read.rows,
        Vector(Vector(Some(V.Vector(List(V.Float(0.5f), V.Float(-1.0f), V.Float(2.0f))))))
      )
    }

  scenario("run pages through a result with next", "run_paging") { session =>
    val insert = cql"INSERT INTO events (p, c) VALUES ($int, $int)".command
    val select = "SELECT c FROM events WHERE p = 1"
    val pages  = StatementOptions(pageSize = Some(10))
    def all(from: Option[PagingState], acc: List[Int]): IO[List[Int]] =
      session.run(select, pages, from).flatMap(rowsOf).flatMap { page =>
        val values = page.rows.toList.collect { case Vector(Some(V.Int(c))) => c }
        assert(page.rows.size <= 10, page.rows.size)
        page.next.fold(IO.pure(acc ++ values))(next => all(Some(next), acc ++ values))
      }
    for
      _      <- ddl(session, "CREATE TABLE events (p int, c int, PRIMARY KEY (p, c))")
      _      <- (0 until 25).toList.traverse_(c => session.execute(insert)((1, c)))
      values <- all(None, Nil)
    yield assertEquals(values, (0 until 25).toList)
  }

  scenario("run: DDL, writes, DESCRIBE and USE", "run_kinds") { session =>
    for
      ks      <- session.keyspace.map(_.getOrElse(""))
      created <- session.run("CREATE TABLE t2 (k int PRIMARY KEY, v text)")
      written <- session.run("INSERT INTO t2 (k, v) VALUES (1, 'one')")
      ddlRows <- session.run("DESCRIBE TABLE t2").flatMap(rowsOf)
      used    <- session.run("USE system")
      now     <- session.keyspace
      local   <- session.run("SELECT cluster_name FROM local").flatMap(rowsOf)
      error   <- expectFailure[CassandraError](session.run("SELEC 1"))
    yield
      created match
        case Outcome.SchemaChanged(change, _) =>
          assertEquals(change, SchemaChange(ChangeType.Created, SchemaTarget.Table(ks, "t2")))
        case other => fail(s"expected SchemaChanged, got $other")
      assert(written.isInstanceOf[Outcome.Done], written)
      assert(
        ddlRows.rows.flatten.exists {
          case Some(V.Text(text)) => text.contains("CREATE TABLE")
          case _                  => false
        },
        ddlRows
      )
      assert(
        used match
          case Outcome.KeyspaceSet("system", _) => true
          case _                                => false
        ,
        used
      )
      assertEquals(now, Some("system"))
      assertEquals(local.rows.size, 1)
      assertEquals(error.kind, ErrorKind.SyntaxError)
  }

  test(s"[$version] otel4s spans and metrics on a real node") {
    def attributes(attrs: Attributes): Map[String, Any] =
      attrs.map(a => a.key.name -> a.value).toMap
    val resources =
      for
        traces    <- TracesTestkit.inMemory[IO]()
        metrics   <- MetricsTestkit.inMemory[IO]()
        telemetry <- Resource.eval(
          Telemetry.fromProviders(traces.tracerProvider, metrics.meterProvider)
        )
        a       <- Resource.eval(address)
        session <- Session.single[IO](
          a,
          SessionConfig[IO](keyspace = Some("system"), telemetry = Some(telemetry))
        )
      yield (traces, metrics, session)
    resources
      .use { (traces, metrics, session) =>
        for
          key <- session.unique(cql"SELECT key FROM local WHERE key = $text".query(text))("local")
          failed  <- session.execute(cql"SELECT nope FROM local".query(text))(Void).attempt
          spans   <- traces.finishedSpans
          metrics <- metrics.collectMetrics
        yield
          assertEquals(key, "local")
          assert(failed.isLeft, failed)
          val select = spans
            .find(_.name == "SELECT system")
            .getOrElse(fail(s"no SELECT span in ${spans.map(_.name)}"))
          val ok = spans
            .filter(_.status.status != StatusCode.Error)
            .map(s => attributes(s.attributes.elements))
          assert(
            ok.exists(_.get("db.query.text").contains("SELECT key FROM local WHERE key = ?")),
            ok
          )
          assert(attributes(select.attributes.elements).contains("server.address"), select)
          val error = spans
            .find(_.status.status == StatusCode.Error)
            .getOrElse(fail(s"no failed span in ${spans.map(_.name)}"))
          assertEquals(
            attributes(error.attributes.elements).get("db.response.status_code"),
            Some("0x2200")
          )
          val duration = metrics
            .find(_.name == "db.client.operation.duration")
            .getOrElse(fail(s"no duration metric in ${metrics.map(_.name)}"))
          assert(duration.data.isInstanceOf[MetricPoints.Histogram], duration)
          assert(metrics.exists(_.name == "db.client.connection.count"), metrics.map(_.name))
      }
      .timeout(Bound)
  }

class Cassandra41Session extends SessionScenarios("cassandra:4.1", "4.1")

class Cassandra50Session extends SessionScenarios("cassandra:5.0", "5.0")
