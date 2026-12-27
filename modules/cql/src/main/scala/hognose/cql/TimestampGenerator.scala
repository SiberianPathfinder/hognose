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

import cats.Applicative
import cats.effect.{Clock, Ref, Temporal}
import cats.syntax.all.*

/** The write timestamp sent with each request (`default_timestamp` of `<query_parameters>`).
  * Cassandra keeps the cell with the highest timestamp, so client-side timestamps make the order of
  * one client's writes the order it issued them in, whichever coordinator handles them.
  */
trait TimestampGenerator[F[_]]:
  /** Microseconds since the epoch for the next request, or `None` to let the server assign it. */
  def next: F[Option[Long]]

object TimestampGenerator:

  /** The wall clock in microseconds (`Clock.realTime`), but always above the previous timestamp: a
    * clock that stands still or goes back yields the previous value plus one. Each generator has
    * its own state; the first value is the clock's.
    */
  def monotonic[F[_]: Temporal]: F[TimestampGenerator[F]] =
    Ref[F].of(Long.MinValue).map { last =>
      new TimestampGenerator[F]:
        def next: F[Option[Long]] =
          Clock[F].realTime.map(_.toMicros).flatMap { now =>
            last.modify { previous =>
              val value = now.max(previous + 1)
              (value, Option(value))
            }
          }
    }

  /** Always `None`: the server assigns timestamps. */
  def server[F[_]: Applicative]: TimestampGenerator[F] = new TimestampGenerator[F]:
    def next: F[Option[Long]] = Applicative[F].pure[Option[Long]](None)
