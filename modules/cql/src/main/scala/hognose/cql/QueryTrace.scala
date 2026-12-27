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

import cats.effect.Temporal
import cats.syntax.all.*
import com.comcast.ip4s.IpAddress
import hognose.cql.codec.all.*
import hognose.protocol.Consistency

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

/** A finished Cassandra trace, from `system_traces.sessions` and `system_traces.events`.
  *
  * @param request
  *   what was traced, e.g. `Execute CQL3 prepared query`.
  * @param duration
  *   how long the coordinator took, microsecond precision.
  * @param parameters
  *   the request's details as the server recorded them: `query`, `consistency_level`,
  *   `page_size`...
  * @param events
  *   in the order they happened, on the coordinator and on the replicas.
  */
final case class QueryTrace(
    id: UUID,
    request: String,
    coordinator: IpAddress,
    client: Option[IpAddress],
    duration: FiniteDuration,
    startedAt: Instant,
    parameters: Map[String, String],
    events: List[TraceEvent]
)

/** One step of a trace.
  *
  * @param id
  *   the `timeuuid` of the event, which orders events.
  * @param source
  *   the node the step ran on.
  * @param sourceElapsed
  *   time since that node started on the request, microsecond precision.
  */
final case class TraceEvent(
    id: UUID,
    activity: String,
    source: IpAddress,
    sourceElapsed: FiniteDuration,
    thread: String
)

/** The trace was not complete after every attempt of [[QueryTrace.fetch]]: Cassandra writes traces
  * asynchronously, and some time after the response.
  */
final case class TraceUnavailable(id: UUID, attempts: Int)
    extends RuntimeException(s"trace $id was not complete after $attempts attempts")

object QueryTrace:

  /** Reads the trace `id` (an [[ExecutionInfo.tracingId]]) through `session`, at consistency ONE
    * like other drivers. The session row is read until its `duration` is set, which happens when
    * the coordinator is done, up to `attempts` times `interval` apart; then the events are read.
    * Fails with [[TraceUnavailable]] when the trace is still missing or unfinished.
    */
  def fetch[F[_]: Temporal](
      session: Session[F],
      id: UUID,
      attempts: Int = 10,
      interval: FiniteDuration = 100.millis
  ): F[QueryTrace] =
    def poll(left: Int): F[Header] =
      session.option(sessions)(id).flatMap {
        case Some(header) if header.duration.isDefined => Temporal[F].pure(header)
        case _ if left > 1 => Temporal[F].sleep(interval) *> poll(left - 1)
        case _             => Temporal[F].raiseError(TraceUnavailable(id, math.max(attempts, 1)))
      }
    for
      header <- poll(math.max(attempts, 1))
      steps  <- session.execute(events)(id)
    yield QueryTrace(
      id,
      header.request.getOrElse(""),
      header.coordinator,
      header.client,
      header.duration.getOrElse(0).toLong.micros,
      header.startedAt,
      header.parameters.getOrElse(Map.empty),
      steps
    )

  /** The columns of `system_traces.sessions` read, as they are present in Cassandra 3.0 to 5.0. */
  private final case class Header(
      request: Option[String],
      coordinator: IpAddress,
      client: Option[IpAddress],
      duration: Option[Int],
      startedAt: Instant,
      parameters: Option[Map[String, String]]
  )

  private val options: StatementOptions =
    StatementOptions(consistency = Some(Consistency.One), idempotent = Some(true))

  private val sessions: Query[UUID, Header] =
    cql"""SELECT request, coordinator, client, duration, started_at, parameters
          FROM system_traces.sessions WHERE session_id = $uuid"""
      .query(
        (text.opt *: inet *: inet.opt *: int.opt *: timestamp *: map(text, text).opt).to[Header]
      )
      .withOptions(_ => options)

  private val events: Query[UUID, TraceEvent] =
    cql"""SELECT event_id, activity, source, source_elapsed, thread
          FROM system_traces.events WHERE session_id = $uuid"""
      .query(timeuuid *: text *: inet *: int *: text)
      .map { case (event, activity, source, elapsed, thread) =>
        TraceEvent(event, activity, source, elapsed.toLong.micros, thread)
      }
      .withOptions(_ => options)
