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
import scodec.bits.ByteVector
import hognose.core.Connection
import hognose.protocol.{Consistency, Value}
import hognose.protocol.message.{
  BatchQuery,
  BatchStatement,
  BatchType,
  Request,
  Response,
  ResultBody
}

/** The BATCH requests of one session; see [[Session.execute]] for what a batch does. */
private[cql] final class BatchRun[F[_]](session: SessionImpl[F])(using F: Temporal[F]):

  def execute(batch: Batch): F[ExecutionInfo] =
    runBatch(batch).flatMap { executed =>
      executed.response match
        case Response.Result(
              ResultBody.Void | ResultBody.SchemaChanged(_) | ResultBody.Rows(_, _)
            ) =>
          F.pure(executed.info)
        case Response.Result(ResultBody.SetKeyspace(name)) =>
          session.setKeyspace(name).as(executed.info)
        case Response.Result(result) =>
          session.fail[ExecutionInfo](UnexpectedResult(batch.describe, resultName(result)))
        case other => session.unexpectedResponse[ExecutionInfo](other, "RESULT")
    }

  def executeConditional(batch: Batch): F[Boolean] =
    runBatch(batch).map(_.response).flatMap {
      case Response.Result(ResultBody.Rows(metadata, rows)) =>
        session.appliedOf(batch.describe, metadata, rows).map(_._1)
      case Response.Result(ResultBody.SetKeyspace(name)) =>
        session.setKeyspace(name) *>
          session.fail[Boolean](UnexpectedResult(batch.describe, "SetKeyspace"))
      case Response.Result(result) =>
        session.fail[Boolean](UnexpectedResult(batch.describe, resultName(result)))
      case other => session.unexpectedResponse[Boolean](other, "RESULT")
    }

  /** Encodes every command of the batch first, then prepares those with markers, each text (and
    * types) once however often the batch repeats it, then sends.
    */
  private def runBatch(batch: Batch): F[Executed] =
    batch.commands
      .traverse { bound =>
        session
          .encodeWith(bound.command.sql, bound.command.encoder, bound.args)
          .map(values => (bound, values))
      }
      .flatMap { encoded =>
        encoded
          .map((bound, _) => (bound.command.sql, bound.command.encoder.types))
          .distinct
          .filter((_, types) => types.nonEmpty)
          .traverse((sql, types) => session.prepared(sql, types, None).map((sql, types) -> _))
          .flatMap { handles =>
            val byText = handles.toMap
            val parts  = encoded.map { (bound, values) =>
              val sql = bound.command.sql
              BatchPart(sql, values, byText.get((sql, bound.command.encoder.types)))
            }
            sendBatch(batch, parts, handles.map(_._2))
          }
      }

  /** The BATCH request. After Unprepared, every statement of the batch is prepared again on that
    * node and the batch is sent once more; a second Unprepared is raised. The error names only one
    * statement, but what drops one (a restart, `ALTER TABLE`) usually drops the others too. The
    * batch is routed like its first prepared statement that has a routing key.
    */
  private def sendBatch(
      batch: Batch,
      parts: List[BatchPart[F]],
      handles: List[Prepared[F]]
  ): F[Executed] =
    val options                                           = batch.options.orElse(session.defaults)
    val reprepare: (Connection[F], ByteVector) => F[Unit] = (connection, _) =>
      handles.traverse_ { handle =>
        handle.current.get.flatMap(cur => session.reprepare(handle)(connection, cur.statement.id))
      }
    (session.timestamps.next, routingOf(parts)).flatMapN { (timestamp, routing) =>
      session.executor.run(
        Exchange(
          batch.describe,
          batchRequest(batch.batchType, options, parts, timestamp),
          session.requestOptionsOf(options),
          options.idempotent.getOrElse(false),
          routing,
          Some(reprepare)
        )
      )
    }

  /** The routing of the first prepared statement of the batch that has one. */
  private def routingOf(parts: List[BatchPart[F]]): F[Option[Routing]] =
    parts
      .traverse { part =>
        part.prepared
          .traverse(_.current.get)
          .map(_.flatMap { cur =>
            session.routingOf(cur.statement, part.values)
          })
      }
      .map(_.flatten.headOption)

  private def batchRequest(
      batchType: BatchType,
      options: StatementOptions,
      parts: List[BatchPart[F]],
      timestamp: Option[Long]
  ): F[Request] =
    for queries <- parts.traverse(batchQuery)
    yield Request.Batch(
      batchType,
      queries,
      options.consistency.getOrElse(Consistency.LocalOne),
      options.serialConsistency,
      timestamp
    )

  private def batchQuery(part: BatchPart[F]): F[BatchQuery] =
    part.prepared match
      case None         => F.pure(BatchQuery(BatchStatement.Text(part.sql), part.values))
      case Some(handle) =>
        handle.current.get.map { cur =>
          BatchQuery(BatchStatement.Prepared(cur.statement.id), part.values)
        }

/** A command of a batch: its text, its encoded values, and its prepared state when it has markers.
  */
private final case class BatchPart[F[_]](
    sql: String,
    values: List[Value],
    prepared: Option[Prepared[F]]
)
