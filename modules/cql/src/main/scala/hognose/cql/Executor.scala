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
import fs2.Stream
import scodec.Err
import scodec.bits.ByteVector
import hognose.core.{CassandraError, Connection}
import hognose.core.net.RequestOptions
import hognose.protocol.{ProtocolException, ProtocolVersion}
import hognose.cql.cluster.NodeInfo
import hognose.protocol.frame.FrameBody
import hognose.protocol.message.{ErrorKind, EventBody, EventType, Request, Response}

/** One request of a session, as the [[Executor]] runs it.
  *
  * @param statement
  *   the CQL text, or the description of a batch, for errors.
  * @param build
  *   the request, built anew for every attempt so that it carries the statement's current prepared
  *   id; its timestamp is fixed beforehand, so retries do not make a write newer.
  * @param routing
  *   the keyspace and routing key of the statement, when known.
  * @param reprepare
  *   prepares the statement whose id a node reported Unprepared again on that node's connection.
  *   `None` for requests without prepared statements.
  */
private[cql] final case class Exchange[F[_]](
    statement: String,
    build: F[Request],
    options: RequestOptions,
    idempotent: Boolean,
    routing: Option[Routing],
    reprepare: Option[(Connection[F], ByteVector) => F[Unit]]
)

/** Where a statement's partition lives: the keyspace of its table and its serialized partition key.
  */
private[cql] final case class Routing(keyspace: String, key: ByteVector)

/** Where a session's requests go: one connection, or the nodes of a cluster. */
/** A response with how it was obtained.
  *
  * @param node
  *   the coordinator as the cluster knows it; `None` for a single connection.
  * @param speculativeExecutions
  *   the executions started beyond the first.
  */
private[cql] final case class Executed(
    response: Response,
    info: ExecutionInfo,
    node: Option[NodeInfo] = None,
    speculativeExecutions: Int = 0
)

private[cql] object Executed:
  /** The message of `frame`, answered by `coordinator`. */
  def of(coordinator: Connection[?], frame: FrameBody[Response]): Executed =
    Executed(frame.message, ExecutionInfo(coordinator.remote, frame.tracingId, frame.warnings))

private[cql] trait Executor[F[_]]:
  def version: ProtocolVersion

  /** Runs the exchange and returns the response; a server ERROR raises
    * [[hognose.core.CassandraError]]. When a node answers Unprepared and the exchange can
    * `reprepare`, the statement is prepared again on that node and sent there once more; a second
    * Unprepared from it is raised. A cluster returns a SchemaChanged result once the nodes agree on
    * the new schema, or it gives up waiting.
    */
  def run(exchange: Exchange[F]): F[Executed]

  /** Sends PREPARE of `sql` and returns the response (a cluster also prepares it on the other
    * nodes).
    */
  def prepare(sql: String): F[Response]

  /** Server events of the given types, from subscription on. */
  def events(types: Set[EventType]): Stream[F, EventBody]

  /** A request has switched the session to keyspace `name` (a SetKeyspace result). */
  def keyspaceChanged(name: String): F[Unit]

  /** The open connections by node, each node named by its address. */
  def pools: F[List[(String, List[Connection[F]])]]

/** The executor of a session on one connection: no retries, no other nodes. */
private[cql] final class SingleExecutor[F[_]](connection: Connection[F])(using F: Temporal[F])
    extends Executor[F]:

  def version: ProtocolVersion = connection.version

  def run(exchange: Exchange[F]): F[Executed] =
    def once: F[Executed] =
      exchange.build
        .flatMap(connection.askFrame(_, exchange.options))
        .map(Executed.of(connection, _))
    exchange.reprepare match
      case None        => once
      case Some(again) =>
        F.recoverWith(once) {
          case error: CassandraError if unpreparedId(error).isDefined =>
            unpreparedId(error).traverse_(id => again(connection, id)) *> once
        }

  def prepare(sql: String): F[Response] = connection.ask(Request.Prepare(sql))

  def events(types: Set[EventType]): Stream[F, EventBody] =
    val wanted = EventType.values.toList.filter(types.contains)
    Stream.resource(connection.eventSubscription).flatMap { subscribed =>
      Stream.eval(connection.ask(Request.Register(wanted))).flatMap {
        case Response.Ready =>
          subscribed.filter(event => types.contains(eventTypeOf(event)))
        case other =>
          Stream.raiseError[F](ProtocolException(Err(s"expected READY, got ${other.opcode}")))
      }
    }

  def keyspaceChanged(name: String): F[Unit] = F.unit

  def pools: F[List[(String, List[Connection[F]])]] =
    F.pure(List(connection.remote.toString -> List(connection)))

/** The id of the prepared statement a node reported unknown. */
private[cql] def unpreparedId(error: CassandraError): Option[ByteVector] = error.kind match
  case ErrorKind.Unprepared(id) => Some(id)
  case _                        => None

/** The event type of an event, as REGISTER names it. */
private[cql] def eventTypeOf(event: EventBody): EventType = event match
  case EventBody.TopologyChange(_, _) => EventType.TopologyChange
  case EventBody.StatusChange(_, _)   => EventType.StatusChange
  case EventBody.SchemaChanged(_)     => EventType.SchemaChange
