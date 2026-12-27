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

import cats.effect.{Resource, Temporal}
import cats.syntax.all.*
import com.comcast.ip4s.{Host, Hostname, IDN, IpAddress, SocketAddress}
import fs2.io.net.Socket
import fs2.io.net.tls.{TLSContext, TLSParameters, TLSSocket}

import java.security.cert.X509Certificate
import javax.net.ssl.{SNIHostName, SSLSession}
import scala.jdk.CollectionConverters.*

/** Client-to-node encryption (Cassandra's `client_encryption_options`).
  *
  * @param context
  *   trusts the servers' certificates (and holds the client's own key for mutual TLS), e.g.
  *   `Network[F].tlsContext.fromKeyStoreFile(...)`.
  * @param parameters
  *   protocols, cipher suites and the like. Server names and the endpoint identification algorithm
  *   are filled in for hostname verification unless set here.
  * @param verifyHostname
  *   check that the server's certificate names the address connected to. For a host name the JSSE
  *   checks it in the TLS handshake (through SNI). For an IP address, which is how every node other
  *   than the contact points is reached, the certificate must list it as an IP subject alternative
  *   name; this is checked after the handshake and before STARTUP, so that no credentials reach a
  *   server that fails it ([[TlsIdentityMismatch]]). Turn it off for certificates that do not name
  *   their nodes; the chain of trust is still checked.
  */
final case class TlsConfig[F[_]](
    context: TLSContext[F],
    parameters: TLSParameters = TLSParameters.Default,
    verifyHostname: Boolean = true
)

/** Wrapping a socket in TLS, and the identity check of [[TlsConfig.verifyHostname]]. */
private[core] object Tls:

  /** The socket wrapped for a client connecting to `host`, and the identity check to run once the
    * handshake is over (a no-op when there is nothing to check after it).
    */
  def client[F[_]: Temporal](
      socket: Socket[F],
      address: SocketAddress[Host],
      config: TlsConfig[F]
  ): Resource[F, (Socket[F], SocketAddress[IpAddress] => F[Unit])] =
    config.context
      .clientBuilder(socket)
      .withParameters(parametersFor(address.host, config))
      .build
      .map { tls =>
        val check = address.host match
          case ip: IpAddress if config.verifyHostname =>
            (remote: SocketAddress[IpAddress]) => verifyIp(tls, ip, remote)
          case _ => (_: SocketAddress[IpAddress]) => Temporal[F].unit
        (tls, check)
      }

  /** `config.parameters` with SNI and the `HTTPS` identification algorithm for a host name, when
    * verifying and not already set.
    */
  private def parametersFor[F[_]](host: Host, config: TlsConfig[F]): TLSParameters =
    val p    = config.parameters
    val name = host match
      case h: Hostname => Some(h.toString)
      case h: IDN      => Some(h.hostname.toString)
      case _           => None
    if !config.verifyHostname then p
    else
      name.fold(p) { n =>
        TLSParameters(
          algorithmConstraints = p.algorithmConstraints,
          applicationProtocols = p.applicationProtocols,
          cipherSuites = p.cipherSuites,
          enableRetransmissions = p.enableRetransmissions,
          endpointIdentificationAlgorithm = p.endpointIdentificationAlgorithm.orElse(Some("HTTPS")),
          maximumPacketSize = p.maximumPacketSize,
          protocols = p.protocols,
          serverNames = p.serverNames.orElse(Some(List(new SNIHostName(n)))),
          sniMatchers = p.sniMatchers,
          useCipherSuitesOrder = p.useCipherSuitesOrder,
          needClientAuth = p.needClientAuth,
          wantClientAuth = p.wantClientAuth,
          handshakeApplicationProtocolSelector = p.handshakeApplicationProtocolSelector
        )
      }

  /** Fails with [[TlsIdentityMismatch]] unless the peer certificate lists `ip` as an IP subject
    * alternative name.
    */
  private def verifyIp[F[_]: Temporal](
      tls: TLSSocket[F],
      ip: IpAddress,
      remote: SocketAddress[IpAddress]
  ): F[Unit] =
    tls.session.flatMap { session =>
      Temporal[F].catchNonFatal(names(session)).flatMap { (ips, all) =>
        if ips.contains(ip) then Temporal[F].unit
        else Temporal[F].raiseError(TlsIdentityMismatch(remote, all))
      }
    }

  /** The IP subject alternative names of the peer certificate, and every name for the message. */
  private def names(session: SSLSession): (List[IpAddress], List[String]) =
    val entries = session.getPeerCertificates.toList.headOption match
      case Some(cert: X509Certificate) =>
        Option(cert.getSubjectAlternativeNames).map(_.asScala.toList).getOrElse(Nil)
      case _ => Nil
    val pairs = entries.flatMap { entry =>
      entry.asScala.toList match
        case (kind: Integer) :: (value: String) :: _ => List((kind.intValue, value))
        case _                                       => Nil
    }
    // 7 is iPAddress in RFC 5280's GeneralName
    val ips    = pairs.collect { case (7, value) => IpAddress.fromString(value) }.flatten
    val labels = pairs.map {
      case (7, value)    => s"IP:$value"
      case (2, value)    => s"DNS:$value"
      case (kind, value) => s"$kind:$value"
    }
    (ips, labels)
