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

import hognose.core.{CassandraError, ConnectionClosed, HeartbeatFailed, TooManyOrphans}
import hognose.protocol.message.{ErrorKind, WriteType}

/** What to do after an attempt of a request failed. */
enum RetryDecision:
  /** Send the request again to the same node. */
  case RetrySame

  /** Send it to the next node of the query plan. */
  case RetryNext

  /** Fail the request with this error. */
  case Rethrow

/** Decides whether a failed attempt is retried. Unprepared is not seen here: the statement is
  * prepared again on that node and the attempt repeated, whatever the policy. When preparing it
  * fails, that error is decided on, as idempotent: the node did not run the statement.
  */
trait RetryPolicy:
  /** @param error
    *   why the attempt failed: a [[hognose.core.CassandraError]] or a
    *   [[hognose.core.ConnectionException]].
    * @param idempotent
    *   whether the statement may be applied twice.
    * @param retries
    *   how many times this request has already been retried (0 after the first attempt fails).
    */
  def decide(error: Throwable, idempotent: Boolean, retries: Int): RetryDecision

object RetryPolicy:

  /** The decisions of the DataStax driver's `DefaultRetryPolicy`:
    *   - ReadTimeout: [[RetryDecision.RetrySame]] when `retries == 0`, `received >= blockFor` and
    *     no data was present (enough replicas answered, but not the one asked for the data);
    *   - WriteTimeout: [[RetryDecision.RetrySame]] when `retries == 0`, the statement is idempotent
    *     and the write type is `BATCH_LOG` (the batch log write timed out, not the batch itself);
    *   - Unavailable: [[RetryDecision.RetryNext]] when `retries == 0`, since the coordinator did
    *     not try the write;
    *   - IsBootstrapping: [[RetryDecision.RetryNext]] always: the node did not run the request;
    *   - [[hognose.core.ConnectionClosed]] before the request was sent: [[RetryDecision.RetryNext]]
    *     always;
    *   - Overloaded, ServerError, TruncateError, and a connection that broke while the request was
    *     in flight ([[hognose.core.ConnectionClosed]], [[hognose.core.HeartbeatFailed]],
    *     [[hognose.core.TooManyOrphans]]): [[RetryDecision.RetryNext]] when idempotent;
    *   - everything else, including ReadFailure, WriteFailure and a client-side
    *     [[hognose.core.RequestTimeout]]: [[RetryDecision.Rethrow]].
    */
  val default: RetryPolicy = (error, idempotent, retries) =>
    import RetryDecision.*
    error match
      case failure: CassandraError => serverDecision(failure.kind, idempotent, retries)
      case closed: ConnectionClosed if !closed.sent                     => RetryNext
      case _: ConnectionClosed | _: HeartbeatFailed | _: TooManyOrphans =>
        if idempotent then RetryNext else Rethrow
      case _ => Rethrow

  /** The decision for an error the server reported, as in the scaladoc of [[default]]. */
  private def serverDecision(kind: ErrorKind, idempotent: Boolean, retries: Int): RetryDecision =
    import RetryDecision.*
    kind match
      case ErrorKind.ReadTimeout(_, received, blockFor, dataPresent) =>
        if retries == 0 && received >= blockFor && !dataPresent then RetrySame else Rethrow
      case ErrorKind.WriteTimeout(_, _, _, WriteType.BatchLog, _) =>
        if retries == 0 && idempotent then RetrySame else Rethrow
      case ErrorKind.Unavailable(_, _, _) =>
        if retries == 0 then RetryNext else Rethrow
      case ErrorKind.IsBootstrapping                                              => RetryNext
      case ErrorKind.Overloaded | ErrorKind.ServerError | ErrorKind.TruncateError =>
        if idempotent then RetryNext else Rethrow
      case _ => Rethrow

  /** Never retries. */
  val never: RetryPolicy = (_, _, _) => RetryDecision.Rethrow
