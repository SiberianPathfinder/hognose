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
import hognose.core.ConnectionConfig
import hognose.core.testkit.{MockPeer, MockServer, Received}
import hognose.protocol.ProtocolVersion.V4
import hognose.protocol.frame.Flags
import hognose.protocol.message.*
import hognose.protocol.types.DataType

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

/** [[ExecutionInfo]] of pages, commands and batches, the Tracing flag on the wire, and
  * [[QueryTrace.fetch]], against a scripted [[MockServer]]. Do not edit to make an implementation
  * pass.
  */
class TracingGoldenSuite extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 60.seconds

  private val config: SessionConfig[IO] = SessionConfig[IO](
    connection = ConnectionConfig[IO](
      protocolVersion = Some(V4),
      connectTimeout = 2.seconds,
      requestTimeout = 2.seconds,
      heartbeatInterval = None
    )
  )

  /** Runs the scripted server next to a session; the client also gets the server's address. */
  private def withSession[A](server: MockPeer => IO[Unit])(
      client: (Session[IO], SocketAddress[Host]) => IO[A]
  ): IO[A] =
    MockServer.resource
      .use { srv =>
        val serverSide = srv.nextPeer().flatMap(peer => peer.handshake(List(V4)) *> server(peer))
        val clientSide = Session.single[IO](srv.address, config).use(client(_, srv.address))
        (serverSide, clientSide).parTupled.map(_._2)
      }
      .timeout(30.seconds)

  private def utf8(s: String): ByteVector = ByteVector(s.getBytes("UTF-8"))

  private val traceId  = UUID.fromString("6f1c2a52-9cc5-11ee-8c90-0242ac120002")
  private val warnings = List("Batch for [ks.t] is of size 6000, exceeding threshold")

  private def column(table: String, name: String, dataType: DataType) =
    ColumnSpec("system_traces", table, name, dataType)

  private def rows(columns: List[ColumnSpec], cells: List[List[Option[ByteVector]]]): Response =
    Response.Result(
      ResultBody.Rows(
        RowsMetadata(columns.size, None, Some(columns)),
        cells.map(_.toVector).toVector
      )
    )

  private def prepared(id: ByteVector, variables: List[ColumnSpec], result: List[ColumnSpec]) =
    Response.Result(
      ResultBody.Prepared(
        id,
        None,
        PreparedMetadata(Nil, variables),
        RowsMetadata(result.size, None, Some(result))
      )
    )

  private def expect[A](received: Received, what: String)(pf: PartialFunction[Request, A]): IO[A] =
    pf.lift(received.request) match
      case Some(a) => IO.pure(a)
      case None    => IO.raiseError(new AssertionError(s"expected $what, got ${received.request}"))

  private def tracingFlag(received: Received): Boolean = received.envelope.flags.has(Flags.Tracing)

  private val nameColumn = ColumnSpec("ks", "users", "name", DataType.Varchar)

  // ---- ExecutionInfo --------------------------------------------------------------------------

  test("a traced page has the Tracing flag on the wire, and its info the id and warnings") {
    val query = cql"SELECT name FROM users".query(text).withOptions(_.copy(tracing = Some(true)))
    withSession { peer =>
      peer.nextRequest().flatMap { received =>
        IO(assert(tracingFlag(received), "the request must ask for tracing")) *>
          peer.respond(
            received,
            rows(List(nameColumn), List(List(Some(utf8("a"))))),
            warnings,
            Some(traceId)
          )
      }
    } { (session, address) =>
      session.page(query)(Void).map { page =>
        assertEquals(page.rows, List("a"))
        assertEquals(page.info.tracingId, Some(traceId))
        assertEquals(page.info.warnings, warnings)
        assertEquals(page.info.coordinator.toString, address.toString)
      }
    }
  }

  test("a command returns its info; without tracing the flag is off and the id empty") {
    val command = cql"TRUNCATE users".command
    withSession { peer =>
      peer.nextRequest().flatMap { received =>
        IO(assert(!tracingFlag(received), "tracing is off by default")) *>
          peer.respond(received, Response.Result(ResultBody.Void), warnings)
      }
    } { (session, address) =>
      session.execute(command)(Void).map { info =>
        assertEquals(info.tracingId, None)
        assertEquals(info.warnings, warnings)
        assertEquals(info.coordinator.toString, address.toString)
      }
    }
  }

  test("a batch returns its info") {
    val batch =
      Batch.logged(cql"TRUNCATE users".command(Void)).withOptions(_.copy(tracing = Some(true)))
    withSession { peer =>
      peer.nextRequest().flatMap { received =>
        IO(assert(tracingFlag(received), "the batch must ask for tracing")) *>
          peer.respond(received, Response.Result(ResultBody.Void), Nil, Some(traceId))
      }
    } { (session, _) =>
      session.execute(batch).map(info => assertEquals(info.tracingId, Some(traceId)))
    }
  }

  // ---- QueryTrace -----------------------------------------------------------------------------

  private val sessionId = column("sessions", "session_id", DataType.Uuid)

  private val sessionColumns = List(
    column("sessions", "request", DataType.Varchar),
    column("sessions", "coordinator", DataType.Inet),
    column("sessions", "client", DataType.Inet),
    column("sessions", "duration", DataType.Int),
    column("sessions", "started_at", DataType.Timestamp),
    column("sessions", "parameters", DataType.Map(DataType.Varchar, DataType.Varchar))
  )

  private val eventColumns = List(
    column("events", "event_id", DataType.Timeuuid),
    column("events", "activity", DataType.Varchar),
    column("events", "source", DataType.Inet),
    column("events", "source_elapsed", DataType.Int),
    column("events", "thread", DataType.Varchar)
  )

  /** A session row; `duration` is null until the coordinator finishes. */
  private def sessionRow(duration: Option[Int]): List[Option[ByteVector]] = List(
    Some(utf8("Execute CQL3 query")),
    Some(hex"0a000001"),
    None,
    duration.map(ByteVector.fromInt(_)),
    Some(ByteVector.fromLong(1700000000000L)),
    // map<text, text> {"query": "SELECT 1"}: [int] count, then [int]-prefixed keys and values
    Some(
      hex"00000001" ++ ByteVector.fromInt(5) ++ utf8("query") ++ ByteVector.fromInt(8) ++ utf8(
        "SELECT 1"
      )
    )
  )

  private val event1 = UUID.fromString("6f1c2a53-9cc5-11ee-8c90-0242ac120002")
  private val event2 = UUID.fromString("6f1c2a54-9cc5-11ee-8c90-0242ac120002")

  private def eventRow(id: UUID, activity: String, elapsed: Int): List[Option[ByteVector]] = List(
    Some(
      ByteVector.fromLong(id.getMostSignificantBits) ++ ByteVector.fromLong(
        id.getLeastSignificantBits
      )
    ),
    Some(utf8(activity)),
    Some(hex"0a000002"),
    Some(ByteVector.fromInt(elapsed)),
    Some(utf8("ReadStage-1"))
  )

  /** PREPARE of the sessions query, then one EXECUTE per entry of `durations`. */
  private def serveSessions(peer: MockPeer, durations: List[Option[Int]]): IO[Unit] =
    for
      prepare <- peer.nextRequest()
      _       <- expect(prepare, "PREPARE of system_traces.sessions") {
        case Request.Prepare(sql, _) if sql.contains("system_traces.sessions") => ()
      }
      _ <- peer.respond(prepare, prepared(hex"01", List(sessionId), sessionColumns))
      _ <- durations.traverse_ { duration =>
        peer.nextRequest().flatMap { execute =>
          expect(execute, "EXECUTE of the sessions query") {
            case Request.Execute(id, _, params) if id == hex"01" =>
              assertEquals(params.consistency, hognose.protocol.Consistency.One)
              assertEquals(
                params.values,
                QueryValues.Positional(
                  List(
                    hognose.protocol.Value.Present(
                      ByteVector.fromLong(traceId.getMostSignificantBits) ++
                        ByteVector.fromLong(traceId.getLeastSignificantBits)
                    )
                  )
                )
              )
          } *> peer.respond(execute, rows(sessionColumns, List(sessionRow(duration))))
        }
      }
    yield ()

  test("fetch reads the session row until its duration is set, then the events") {
    withSession { peer =>
      for
        _       <- serveSessions(peer, List(None, Some(1500)))
        prepare <- peer.nextRequest()
        _       <- expect(prepare, "PREPARE of system_traces.events") {
          case Request.Prepare(sql, _) if sql.contains("system_traces.events") => ()
        }
        _ <- peer.respond(
          prepare,
          prepared(hex"02", List(column("events", "session_id", DataType.Uuid)), eventColumns)
        )
        execute <- peer.nextRequest()
        _       <- peer.respond(
          execute,
          rows(
            eventColumns,
            List(
              eventRow(event1, "Parsing SELECT 1", 120),
              eventRow(event2, "Read 1 live rows", 480)
            )
          )
        )
      yield ()
    } { (session, _) =>
      QueryTrace.fetch(session, traceId, attempts = 3, interval = 10.millis).map { trace =>
        assertEquals(
          trace,
          QueryTrace(
            traceId,
            "Execute CQL3 query",
            ip"10.0.0.1",
            None,
            1500.micros,
            Instant.ofEpochMilli(1700000000000L),
            Map("query" -> "SELECT 1"),
            List(
              TraceEvent(event1, "Parsing SELECT 1", ip"10.0.0.2", 120.micros, "ReadStage-1"),
              TraceEvent(event2, "Read 1 live rows", ip"10.0.0.2", 480.micros, "ReadStage-1")
            )
          )
        )
      }
    }
  }

  test("fetch fails with TraceUnavailable when the trace stays unfinished") {
    withSession(serveSessions(_, List(None, None))) { (session, _) =>
      QueryTrace.fetch(session, traceId, attempts = 2, interval = 10.millis).attempt.map { result =>
        assertEquals(result, Left(TraceUnavailable(traceId, 2)))
      }
    }
  }
