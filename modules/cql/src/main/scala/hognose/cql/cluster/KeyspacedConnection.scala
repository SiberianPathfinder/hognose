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

import cats.effect.{Ref, Resource, Temporal}
import cats.syntax.all.*
import com.comcast.ip4s.{IpAddress, SocketAddress}
import fs2.Stream
import hognose.core.{Compression, Connection}
import hognose.core.net.RequestOptions
import hognose.protocol.{Consistency, ProtocolVersion}
import hognose.protocol.frame.FrameBody
import hognose.protocol.message.{EventBody, QueryParameters, Request, Response}

/** A pooled connection that follows the session's keyspace: before each request, when the keyspace
  * the session last switched to (`wanted`) is not the one this connection last switched to, it
  * sends `USE "<keyspace>"` first.
  */
private[cluster] final class KeyspacedConnection[F[_]] private (
    underlying: Connection[F],
    wanted: Ref[F, Option[String]],
    current: Ref[F, Option[String]]
)(using F: Temporal[F])
    extends Connection[F]:

  def remote: SocketAddress[IpAddress]     = underlying.remote
  def version: ProtocolVersion             = underlying.version
  def supported: Map[String, List[String]] = underlying.supported
  def compression: Option[Compression]     = underlying.compression

  def send(request: Request, options: RequestOptions): F[FrameBody[Response]] =
    sync *> underlying.send(request, options)

  def ask(request: Request, options: RequestOptions): F[Response] =
    sync *> underlying.ask(request, options)

  def askFrame(request: Request, options: RequestOptions): F[FrameBody[Response]] =
    sync *> underlying.askFrame(request, options)

  def events: Stream[F, EventBody]                         = underlying.events
  def eventSubscription: Resource[F, Stream[F, EventBody]] = underlying.eventSubscription
  def closed: F[Option[Throwable]]                         = underlying.closed
  def inFlight: F[Int]                                     = underlying.inFlight

  private def sync: F[Unit] =
    (wanted.get, current.get).flatMapN {
      case (Some(name), seen) if !seen.contains(name) =>
        underlying.ask(
          Request.Query(KeyspacedConnection.use(name), QueryParameters(Consistency.One))
        ) *>
          current.set(Some(name))
      case _ => F.unit
    }

private[cluster] object KeyspacedConnection:
  /** `connection`, switching to the keyspace in `wanted` before requests. */
  def apply[F[_]: Temporal](
      connection: Connection[F],
      wanted: Ref[F, Option[String]]
  ): F[Connection[F]] =
    Ref[F].of(Option.empty[String]).map(new KeyspacedConnection(connection, wanted, _))

  /** `USE "<name>"`, with the name quoted, as SetKeyspace reports it unquoted. */
  def use(name: String): String = "USE \"" + name.replace("\"", "\"\"") + "\""
