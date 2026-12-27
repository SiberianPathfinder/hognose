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

import cats.effect.{Deferred, IO, Resource}
import cats.syntax.all.*
import com.comcast.ip4s.*
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.sdk.metrics.data.{MetricData, MetricPoints, PointData}
import org.typelevel.otel4s.sdk.testkit.metrics.MetricsTestkit
import org.typelevel.otel4s.sdk.testkit.trace.TracesTestkit
import org.typelevel.otel4s.sdk.trace.data.SpanData
import org.typelevel.otel4s.trace.{SpanKind, StatusCode}
import scodec.bits.*
import hognose.cql.codec.all.*
import hognose.core.ConnectionConfig
import hognose.core.net.RequestOptions
import hognose.core.testkit.{MockPeer, MockServer}
import hognose.protocol.ProtocolVersion.V4
import hognose.protocol.message.*
import hognose.protocol.types.DataType

import java.util.UUID
import scala.concurrent.duration.*

/** The spans and metrics of [[Telemetry]] for a single-node session, against a scripted
  * [[MockServer]] and the in-memory otel4s SDK. Do not edit to make an implementation pass.
  */
class TelemetryGoldenSuite extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 60.seconds

  /** The in-memory SDK and a session config that reports to it. */
  private final case class Otel(
      traces: TracesTestkit[IO],
      metrics: MetricsTestkit[IO],
      config: SessionConfig[IO]
  )

  private def otel(captureQueryText: Boolean = true): Resource[IO, Otel] =
    for
      traces    <- TracesTestkit.inMemory[IO]()
      metrics   <- MetricsTestkit.inMemory[IO]()
      telemetry <- Resource.eval(
        Telemetry.fromProviders(traces.tracerProvider, metrics.meterProvider, captureQueryText)
      )
    yield Otel(
      traces,
      metrics,
      SessionConfig[IO](
        connection = ConnectionConfig[IO](
          protocolVersion = Some(V4),
          connectTimeout = 2.seconds,
          requestTimeout = 2.seconds,
          heartbeatInterval = None
        ),
        keyspace = Some("ks"),
        telemetry = Some(telemetry)
      )
    )

  /** Runs the scripted server (after the handshake and the `USE ks` of the session) next to the
    * client, which also gets the server's address.
    */
  private def withSession[A](o: Otel)(server: MockPeer => IO[Unit])(
      client: (Session[IO], SocketAddress[Host]) => IO[A]
  ): IO[A] =
    MockServer.resource
      .use { srv =>
        val serverSide = srv.nextPeer().flatMap { peer =>
          peer.handshake(List(V4)) *>
            peer
              .nextRequest()
              .flatMap(use =>
                peer.respond(use, Response.Result(ResultBody.SetKeyspace("ks")))
              ) *> server(peer)
        }
        val clientSide = Session.single[IO](srv.address, o.config).use(client(_, srv.address))
        (serverSide, clientSide).parTupled.map(_._2)
      }
      .timeout(30.seconds)

  private def attributes(attrs: Attributes): Map[String, Any] =
    attrs.map(a => a.key.name -> a.value).toMap

  /** The finished spans with these names, read in one go: reading drains the exporter. */
  private def spansNamed(o: Otel, names: String*): IO[List[SpanData]] =
    o.traces.finishedSpans.flatMap { spans =>
      names.toList.traverse { name =>
        spans.find(_.name == name) match
          case Some(span) => IO.pure(span)
          case None => IO.raiseError(new AssertionError(s"no span $name in ${spans.map(_.name)}"))
      }
    }

  private def spanNamed(o: Otel, name: String): IO[SpanData] =
    spansNamed(o, name).map(_.head)

  private def metricNamed(o: Otel, name: String): IO[MetricData] =
    o.metrics.collectMetrics.flatMap { metrics =>
      metrics.find(_.name == name) match
        case Some(metric) => IO.pure(metric)
        case None         =>
          IO.raiseError(new AssertionError(s"no metric $name in ${metrics.map(_.name)}"))
    }

  /** The long points of a sum metric by attributes. */
  private def longPoints(metric: MetricData): Map[Map[String, Any], Long] =
    metric.data match
      case sum: MetricPoints.Sum =>
        sum.points.toVector.collect { case p: PointData.LongNumber =>
          attributes(p.attributes) -> p.value
        }.toMap
      case other => fail(s"${metric.name} is not a sum: $other")

  private val nameColumn = ColumnSpec("ks", "users", "name", DataType.Varchar)
  private val traceId    = UUID.fromString("6f1c2a52-9cc5-11ee-8c90-0242ac120002")

  private def names(values: String*): Response =
    Response.Result(
      ResultBody.Rows(
        RowsMetadata(1, None, Some(List(nameColumn))),
        values.map(v => Vector(Some(ByteVector(v.getBytes("UTF-8"))))).toVector
      )
    )

  private val selectNames = cql"SELECT name FROM users".query(text)

  // ---- spans ----------------------------------------------------------------------------------

  test("a page is a CLIENT span named after the operation and keyspace, with its attributes") {
    otel().use { o =>
      val traced = selectNames.withOptions(_.copy(tracing = Some(true)))
      withSession(o) { peer =>
        peer.nextRequest().flatMap(r => peer.respond(r, names("a"), List("slow"), Some(traceId)))
      } { (session, address) =>
        session.page(traced)(Void).as(address)
      }.flatMap { address =>
        spanNamed(o, "SELECT ks").map { span =>
          assertEquals(span.kind, SpanKind.Client)
          assertEquals(span.status.status, StatusCode.Unset)
          assertEquals(
            attributes(span.attributes.elements),
            Map[String, Any](
              "db.system.name"              -> "cassandra",
              "db.operation.name"           -> "SELECT",
              "db.namespace"                -> "ks",
              "db.query.text"               -> "SELECT name FROM users",
              "cassandra.consistency.level" -> "local_one",
              "cassandra.page.size"         -> 5000L,
              "cassandra.query.idempotent"  -> false,
              "server.address"              -> address.host.toString,
              "server.port"                 -> address.port.value.toLong,
              "cassandra.trace.id"          -> traceId.toString
            )
          )
          assertEquals(
            span.events.elements.map(e => (e.name, attributes(e.attributes.elements))).toList,
            List("cassandra.warning" -> Map[String, Any]("cassandra.warning.message" -> "slow"))
          )
        }
      }
    }
  }

  test("a server ERROR sets the status, error.type and db.response.status_code") {
    otel().use { o =>
      withSession(o) { peer =>
        peer.nextRequest().flatMap { r =>
          peer.respond(r, Response.Error(ErrorBody(ErrorKind.Invalid, "unknown table users")))
        }
      } { (session, _) =>
        session.execute(selectNames)(Void).attempt
      }.flatMap { result =>
        IO(assert(result.isLeft, s"expected a failure, got $result")) *>
          spanNamed(o, "SELECT ks").map { span =>
            val attrs = attributes(span.attributes.elements)
            assertEquals(span.status.status, StatusCode.Error)
            assertEquals(attrs.get("error.type"), Some("0x2200"))
            assertEquals(attrs.get("db.response.status_code"), Some("0x2200"))
            assert(
              span.events.elements.exists(_.name == "exception"),
              "the exception is recorded"
            )
          }
      }
    }
  }

  test("the password of a role is not in db.query.text") {
    otel().use { o =>
      withSession(o)(peer =>
        peer.nextRequest().flatMap(r => peer.respond(r, Response.Result(ResultBody.Void)))
      ) { (session, _) =>
        session.execute(cql"CREATE USER bob WITH PASSWORD 's3cret'".command)(Void)
      } *> spanNamed(o, "CREATE ks").map { span =>
        assertEquals(
          attributes(span.attributes.elements).get("db.query.text"),
          Some("CREATE USER bob WITH PASSWORD '***'")
        )
      }
    }
  }

  test("without captureQueryText the span has no db.query.text") {
    otel(captureQueryText = false).use { o =>
      withSession(o)(peer => peer.nextRequest().flatMap(r => peer.respond(r, names("a")))) {
        (session, _) => session.execute(selectNames)(Void)
      } *> spanNamed(o, "SELECT ks").map { span =>
        assertEquals(attributes(span.attributes.elements).get("db.query.text"), None)
      }
    }
  }

  /** Everything a span exports as text. */
  private def exported(span: SpanData): String =
    (attributes(span.attributes.elements) ::
      span.events.elements.toList.map(e => e.name -> attributes(e.attributes.elements)) :::
      List(span.status)).mkString("\n")

  test("without captureQueryText neither a failure nor a warning shows the statement") {
    val select = "SELECT name FROM users WHERE email = 'ada@example.com' oops"
    otel(captureQueryText = false).use { o =>
      withSession(o) { peer =>
        peer.nextRequest().flatMap { r =>
          val message = "line 1:55 mismatched input 'oops' (... = 'ada@example.com' [oops]...)"
          peer.respond(r, Response.Error(ErrorBody(ErrorKind.SyntaxError, message)))
        } *> peer.nextRequest().flatMap { r =>
          peer.respond(r, names("a"), List(s"Read 1 live rows and 9 tombstones for query $select"))
        }
      } { (session, _) =>
        session.run(select).attempt *> session.run(select)
      } *> o.traces.finishedSpans.map { spans =>
        val selects = spans.filter(_.name == "SELECT ks")
        assertEquals(selects.size, 2)
        selects.foreach(s => assert(!exported(s).contains("ada@example.com"), exported(s)))
        val events = selects.flatMap(_.events.elements)
        assertEquals(events.map(_.name).sorted, List("cassandra.warning", "exception"))
        assertEquals(
          events.find(_.name == "exception").map(e => attributes(e.attributes.elements)),
          Some(Map[String, Any]("exception.type" -> "hognose.core.CassandraError"))
        )
        assertEquals(selects.count(_.status.status == StatusCode.Error), 1)
      }
    }
  }

  test("a password the server quotes in an error is not in the span") {
    otel().use { o =>
      withSession(o) { peer =>
        peer.nextRequest().flatMap { r =>
          val message = "line 1:53 mismatched input 'oops' (...= 's3cret' AND LOGIN = [oops]...)"
          peer.respond(r, Response.Error(ErrorBody(ErrorKind.SyntaxError, message)))
        }
      } { (session, _) =>
        session.run("CREATE ROLE bob WITH PASSWORD = 's3cret' AND LOGIN = oops").attempt
      } *> spanNamed(o, "CREATE ks").map { span =>
        assert(!exported(span).contains("s3cret"), exported(span))
        assert(exported(span).contains("line 1:53"), exported(span))
      }
    }
  }

  test("an instrumented request is built once per attempt") {
    otel().use { o =>
      IO.ref(0).flatMap { built =>
        val build    = built.updateAndGet(_ + 1).map(n => Request.Prepare(s"build $n"))
        val exchange = Exchange[IO]("s", build, RequestOptions.default, false, None, None)
        val remote   = SocketAddress(ip"127.0.0.1", port"9042")
        val executor = new Executor[IO]:
          def version = V4
          // two attempts
          def run(exchange: Exchange[IO]) = (exchange.build, exchange.build).tupled.map { both =>
            assertEquals(both, (Request.Prepare("build 1"), Request.Prepare("build 2")))
            Executed(Response.Ready, ExecutionInfo(remote, None, Nil))
          }
          def prepare(sql: String)          = IO.pure(Response.Ready)
          def events(types: Set[EventType]) = fs2.Stream.empty
          def keyspaceChanged(name: String) = IO.unit
          def pools                         = IO.pure(Nil)
        Telemetry
          .instrument(o.config.telemetry.get, executor, IO.none)
          .use(_.run(exchange) *> built.get)
          .assertEquals(2)
      }
    }
  }

  test("a batch is BATCH, a prepare PREPARE") {
    otel().use { o =>
      val insert = cql"INSERT INTO users (id, name) VALUES ($int, $text)".command
      withSession(o) { peer =>
        for
          prepare <- peer.nextRequest()
          _       <- peer.respond(
            prepare,
            Response.Result(
              ResultBody.Prepared(
                hex"01",
                None,
                PreparedMetadata(
                  Nil,
                  List(ColumnSpec("ks", "users", "id", DataType.Int), nameColumn)
                ),
                RowsMetadata.empty
              )
            )
          )
          batch <- peer.nextRequest()
          _     <- peer.respond(batch, Response.Result(ResultBody.Void))
        yield ()
      } { (session, _) =>
        session.execute(Batch.logged(insert((1, "a"))))
      } *> spansNamed(o, "PREPARE ks", "BATCH ks").map { spans =>
        val (prepare, batch) = (spans(0), spans(1))
        assertEquals(
          attributes(prepare.attributes.elements).get("db.query.text"),
          Some("INSERT INTO users (id, name) VALUES (?, ?)")
        )
        assertEquals(attributes(batch.attributes.elements).get("db.operation.name"), Some("BATCH"))
      }
    }
  }

  // ---- metrics --------------------------------------------------------------------------------

  test("db.client.operation.duration records every request with its operation and server") {
    otel().use { o =>
      withSession(o)(peer => peer.nextRequest().flatMap(r => peer.respond(r, names("a")))) {
        (session, address) => session.execute(selectNames)(Void).as(address)
      }.flatMap { address =>
        metricNamed(o, "db.client.operation.duration").map { metric =>
          assertEquals(metric.unit, Some("s"))
          val points = metric.data match
            case h: MetricPoints.Histogram => h.points.toVector
            case other                     => fail(s"not a histogram: $other")
          val select =
            points.filter(p => attributes(p.attributes).get("db.operation.name").contains("SELECT"))
          assertEquals(
            select.map(p => attributes(p.attributes)),
            Vector(
              Map[String, Any](
                "db.system.name"    -> "cassandra",
                "db.operation.name" -> "SELECT",
                "db.namespace"      -> "ks",
                "server.address"    -> address.host.toString,
                "server.port"       -> address.port.value.toLong
              )
            )
          )
          assertEquals(select.flatMap(_.stats.map(_.count)), Vector(1L))
        }
      }
    }
  }

  test("the pool's connection is idle between requests and used with one in flight") {
    otel().use { o =>
      (Deferred[IO, Unit], Deferred[IO, Unit]).flatMapN { (received, release) =>
        withSession(o) { peer =>
          peer.nextRequest().flatMap { r =>
            received.complete(()) *> release.get *> peer.respond(r, names("a"))
          }
        } { (session, address) =>
          val pool                                                                = address.toString
          def state(points: Map[Map[String, Any], Long], s: String): Option[Long] =
            points.collectFirst {
              case (attrs, value)
                  if attrs.get("db.client.connection.pool.name").contains(pool) &&
                    attrs.get("db.client.connection.state").contains(s) =>
                value
            }
          def pending(points: Map[Map[String, Any], Long]): Option[Long] =
            points.collectFirst {
              case (attrs, value) if attrs.get("db.client.connection.pool.name").contains(pool) =>
                value
            }
          for
            idle <- metricNamed(o, "db.client.connection.count").map(longPoints)
            _ <- IO(assertEquals((state(idle, "idle"), state(idle, "used")), (Some(1L), Some(0L))))
            running <- session.execute(selectNames)(Void).start
            _       <- received.get
            busy    <- metricNamed(o, "db.client.connection.count").map(longPoints)
            waiting <- metricNamed(o, "db.client.connection.pending_requests").map(longPoints)
            _       <- release.complete(())
            _       <- running.joinWithNever
          yield
            assertEquals((state(busy, "idle"), state(busy, "used")), (Some(0L), Some(1L)))
            assertEquals(pending(waiting), Some(1L))
        }
      }
    }
  }
