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

package hognose.core

import hognose.protocol.ProtocolVersion
import hognose.protocol.frame.Envelope

import scala.concurrent.duration.*

/** Settings of one connection.
  *
  * @param protocolVersion
  *   `None` negotiates: the highest of v5 and v4 that the server lists in `PROTOCOL_VERSIONS`, v4
  *   when it lists none, and v4 again on a new connection if the server rejects v5 at STARTUP.
  *   `Some` pins the version and never falls back.
  * @param authenticator
  *   required when the server answers STARTUP with AUTHENTICATE.
  * @param connectTimeout
  *   for the TCP connection and for the whole handshake, separately.
  * @param requestTimeout
  *   default per-request timeout, see [[hognose.core.net.RequestOptions.timeout]].
  * @param maxInFlight
  *   requests waiting for a response at once, at most 32767; further ones wait for their turn,
  *   within their timeout.
  * @param maxOrphans
  *   timed-out requests without a late response before the connection is considered dead.
  * @param heartbeatInterval
  *   after this long without reading anything, send OPTIONS; no answer within `requestTimeout`
  *   closes the connection with [[HeartbeatFailed]]. `None` disables heartbeats.
  * @param driverName
  *   STARTUP `DRIVER_NAME`, shown in `system_views.clients`.
  * @param driverVersion
  *   STARTUP `DRIVER_VERSION`.
  * @param compression
  *   offered in STARTUP when the server lists it in SUPPORTED `COMPRESSION`; otherwise the
  *   connection runs uncompressed. [[Connection.compression]] tells which.
  * @param tls
  *   encrypts the connection; see [[TlsConfig]].
  * @param wire
  *   receives the connection's lifecycle and every frame it sends and receives, for a wire log; see
  *   [[WireListener]] and [[WireEvent]]. `None` costs nothing.
  */
final case class ConnectionConfig[F[_]](
    protocolVersion: Option[ProtocolVersion] = None,
    authenticator: Option[Authenticator[F]] = None,
    connectTimeout: FiniteDuration = 5.seconds,
    requestTimeout: FiniteDuration = 12.seconds,
    maxInFlight: Int = 2048,
    maxOrphans: Int = 256,
    heartbeatInterval: Option[FiniteDuration] = Some(30.seconds),
    maxBodySize: Int = Envelope.DefaultMaxBodySize,
    driverName: String = "hognose",
    driverVersion: String = BuildInfo.version,
    compression: Option[Compression] = None,
    tls: Option[TlsConfig[F]] = None,
    wire: Option[WireListener[F]] = None
)
