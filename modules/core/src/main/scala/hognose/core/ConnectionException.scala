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

import com.comcast.ip4s.{IpAddress, SocketAddress}
import hognose.protocol.ProtocolVersion

import scala.concurrent.duration.FiniteDuration
import scala.util.control.NoStackTrace

/** Failures of the connection itself, as opposed to errors the server reports for a request. */
sealed abstract class ConnectionException(message: String, cause: Option[Throwable])
    extends RuntimeException(message, cause.orNull)

/** The connection is closed, or closed while the request was in flight.
  *
  * @param cause
  *   why it closed: the peer went away, the bytes broke the protocol, a heartbeat went unanswered,
  *   too many requests timed out; `None` when it was closed on purpose.
  * @param sent
  *   whether the request may have reached the server. When false it never left, so it is safe to
  *   send again, also when it is not idempotent.
  */
final case class ConnectionClosed(
    remote: SocketAddress[IpAddress],
    cause: Option[Throwable],
    sent: Boolean = true
) extends ConnectionException(
      cause.fold(s"connection to $remote is closed")(c =>
        s"connection to $remote closed: ${c.getMessage}"
      ),
      cause
    )

/** No response arrived within `timeout`. The request may still have been executed. */
final case class RequestTimeout(remote: SocketAddress[IpAddress], timeout: FiniteDuration)
    extends ConnectionException(s"no response from $remote within $timeout", None)
    with NoStackTrace

/** More requests timed out without a late response than the connection tolerates; it is closed with
  * this as the cause, since a server that stopped answering would otherwise exhaust stream ids.
  */
final case class TooManyOrphans(remote: SocketAddress[IpAddress], orphans: Int)
    extends ConnectionException(
      s"$orphans requests to $remote timed out without any late response",
      None
    )
    with NoStackTrace

/** A heartbeat OPTIONS went unanswered; the connection is closed with this as the cause. */
final case class HeartbeatFailed(remote: SocketAddress[IpAddress], cause: Throwable)
    extends ConnectionException(s"heartbeat to $remote failed: ${cause.getMessage}", Some(cause))

/** The server rejected the credentials, or authentication could not complete. */
final case class AuthenticationFailed(remote: SocketAddress[IpAddress], reason: String)
    extends ConnectionException(s"authentication with $remote failed: $reason", None)

/** The server does not speak `requested`: it answered STARTUP with a ProtocolError. */
final case class UnsupportedProtocolVersion(
    remote: SocketAddress[IpAddress],
    requested: ProtocolVersion,
    serverMessage: String
) extends ConnectionException(
      s"$remote does not support protocol v${requested.number}: $serverMessage",
      None
    )

/** The TLS handshake failed: the server's certificate is not trusted or does not name the host
  * connected to, or the two sides share no protocol or cipher suite.
  */
final case class TlsHandshakeFailed(remote: SocketAddress[IpAddress], cause: Throwable)
    extends ConnectionException(
      s"TLS handshake with $remote failed: ${cause.getMessage}",
      Some(cause)
    )

/** The server's certificate, though trusted, does not list the IP address connected to among its
  * subject alternative names; see [[TlsConfig.verifyHostname]].
  *
  * @param names
  *   the subject alternative names of the certificate, as `IP:...` and `DNS:...`.
  */
final case class TlsIdentityMismatch(remote: SocketAddress[IpAddress], names: List[String])
    extends ConnectionException(
      s"the TLS certificate of $remote does not name ${remote.host}; it names " +
        (if names.isEmpty then "nothing" else names.mkString(", ")),
      None
    )
    with NoStackTrace
