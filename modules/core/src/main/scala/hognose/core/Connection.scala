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

import cats.effect.{Outcome, Resource, Temporal}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import com.comcast.ip4s.{Host, IpAddress, SocketAddress}
import fs2.Stream
import fs2.io.net.{Network, Socket, SocketOption}
import scodec.Err
import hognose.core.net.{FrameTransport, Multiplexer, RequestOptions}
import hognose.protocol.{ProtocolException, ProtocolVersion}
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.frame.FrameBody
import hognose.protocol.message.{ErrorBody, ErrorKind, EventBody, Request, Response}

import scala.concurrent.duration.{Duration, FiniteDuration}

/** One open, authenticated connection to one node, multiplexing concurrent requests.
  *
  * Obtained from [[Connection.open]]; closing the resource closes the socket. When the connection
  * dies on its own (peer gone, protocol violation, failed heartbeat, too many timeouts), every
  * waiting and later request fails with [[ConnectionClosed]] and [[closed]] completes; reconnecting
  * is the caller's job.
  */
trait Connection[F[_]]:
  def remote: SocketAddress[IpAddress]

  /** The protocol version agreed in the handshake. */
  def version: ProtocolVersion

  /** The server's SUPPORTED options from the handshake (`CQL_VERSION`, `COMPRESSION`, ...). */
  def supported: Map[String, List[String]]

  /** The compression agreed in STARTUP, if any. */
  def compression: Option[Compression]

  /** Sends one request and returns the whole response frame; an ERROR is returned as a value. */
  def send(
      request: Request,
      options: RequestOptions = RequestOptions.default
  ): F[FrameBody[Response]]

  /** Sends one request and returns the response message; an ERROR fails with [[CassandraError]],
    * carrying the statement text for QUERY and PREPARE.
    */
  def ask(request: Request, options: RequestOptions = RequestOptions.default): F[Response]

  /** Like [[ask]], but returns the whole response frame: the tracing id, the warnings and the
    * custom payload along with the message.
    */
  def askFrame(
      request: Request,
      options: RequestOptions = RequestOptions.default
  ): F[FrameBody[Response]]

  /** Server events from the moment of subscription; the server sends them only after a REGISTER on
    * this connection. A subscriber that falls more than 1024 events behind holds back every
    * response, so consume what you subscribe to.
    */
  def events: Stream[F, EventBody]

  /** Like [[events]], but subscribed by the time the resource is acquired: acquire it, then send
    * REGISTER, and no event can be missed.
    */
  def eventSubscription: Resource[F, Stream[F, EventBody]]

  /** Completes when the connection closes, with the cause (`None` when closed on purpose). */
  def closed: F[Option[Throwable]]

  /** Requests sent on this connection and still waiting for their response. */
  def inFlight: F[Int]

object Connection:

  /** Connects to `address` and completes the handshake:
    *   1. TCP connect, failing with a `java.util.concurrent.TimeoutException` after
    *      `config.connectTimeout` (the address may be a host name, so it is not yet a
    *      [[RequestTimeout]]). With `config.tls` the socket is wrapped in TLS, whose handshake runs
    *      with the first write; its failure is [[TlsHandshakeFailed]].
    *   1. OPTIONS in a v4 envelope → SUPPORTED. With TLS to an IP address, the certificate is
    *      checked to name it here ([[TlsIdentityMismatch]], see [[TlsConfig.verifyHostname]]). The
    *      version is `config.protocolVersion` if set, otherwise the highest of v5 and v4 whose
    *      number appears in `PROTOCOL_VERSIONS` (entries look like `"5/v5"`; beta entries like
    *      `"6/v6-beta"` are ignored), or v4 when the key is missing.
    *   1. STARTUP in that version with `CQL_VERSION` 3.0.0, `DRIVER_NAME` and `DRIVER_VERSION`, and
    *      `COMPRESSION` when `config.compression` is set and SUPPORTED lists it. Compression is
    *      turned on in the transport before STARTUP leaves (which is itself never compressed).
    *      - READY: done.
    *      - AUTHENTICATE: run the [[Authenticator]] (AUTH_RESPONSE / AUTH_CHALLENGE /
    *        AUTH_SUCCESS); no authenticator, an ERROR, or a failing session fail with
    *        [[AuthenticationFailed]].
    *      - ERROR ProtocolError: [[UnsupportedProtocolVersion]]. When the version was negotiated
    *        (not pinned) and was v5, the connection is dropped and the whole procedure repeats on a
    *        new connection pinned to v4, as Cassandra closes the connection after this error.
    *      - Any other ERROR: [[CassandraError]].
    *   1. Starts the heartbeat, if configured.
    *
    * Steps 2 and 3 together fail with a [[RequestTimeout]] after `config.connectTimeout`. Every
    * failure releases the socket.
    */
  def open[F[_]: Temporal: Network](
      address: SocketAddress[Host],
      config: ConnectionConfig[F] = ConnectionConfig[F]()
  ): Resource[F, Connection[F]] =
    establish(address, config).handleErrorWith {
      case UnsupportedProtocolVersion(_, V5, _) if config.protocolVersion.isEmpty =>
        establish(address, config.copy(protocolVersion = Some(V4)))
      case other => Resource.eval(Temporal[F].raiseError[Connection[F]](other))
    }

  /** What the handshake agreed on. */
  private final case class Negotiated(
      version: ProtocolVersion,
      supported: Map[String, List[String]],
      compression: Option[Compression]
  )

  /** The handshake of steps 2 and 3 over an already running multiplexer and its transport. */
  private def handshake[F[_]: Temporal](
      mux: Multiplexer[F],
      transport: FrameTransport[F],
      verifyPeer: F[Unit],
      config: ConnectionConfig[F]
  ): F[Negotiated] =
    for
      supported <- supportedOptions(mux)
      _         <- verifyPeer
      version     = chooseVersion(supported, config.protocolVersion)
      compression = chooseCompression(supported, config.compression)
      _ <- compression.traverse_(transport.enableCompression)
      _ <- startup(mux, version, compression, config)
    yield Negotiated(version, supported, compression)

  /** `wanted`, when SUPPORTED lists its name under `COMPRESSION`. */
  private def chooseCompression(
      supported: Map[String, List[String]],
      wanted: Option[Compression]
  ): Option[Compression] =
    wanted.filter(c => supported.getOrElse("COMPRESSION", Nil).contains(c.name))

  /** Picks the version from SUPPORTED as described in [[open]]. */
  private[core] def chooseVersion(
      supported: Map[String, List[String]],
      pinned: Option[ProtocolVersion]
  ): ProtocolVersion =
    pinned.getOrElse {
      if supported.getOrElse("PROTOCOL_VERSIONS", Nil).contains("5/v5") then V5 else V4
    }

  /** One connection attempt: connect, start the multiplexer, handshake, start the heartbeat. Every
    * failure releases what was acquired so far. With [[ConnectionConfig.wire]], each step is
    * reported, and a failure as [[WireEvent.Failed]].
    */
  private def establish[F[_]: Temporal: Network](
      address: SocketAddress[Host],
      config: ConnectionConfig[F]
  ): Resource[F, Connection[F]] =
    Resource.eval(WireTap(config.wire)).flatMap { tap =>
      (Resource.eval(tap.emit(WireEvent.Connecting(tap.connection, address))) >>
        attempt(address, config, tap)).handleErrorWith { (cause: Throwable) =>
        Resource.eval(
          tap.emit(WireEvent.Failed(tap.connection, address, cause)) >>
            Temporal[F].raiseError[Connection[F]](cause)
        )
      }
    }

  private def attempt[F[_]: Temporal: Network](
      address: SocketAddress[Host],
      config: ConnectionConfig[F],
      tap: WireTap[F]
  ): Resource[F, Connection[F]] =
    for
      plain  <- connect(address, config.connectTimeout)
      remote <- Resource.eval(peerOf(plain))
      _      <- Resource.eval(
        tap.emit(WireEvent.Connected(tap.connection, remote, localOf(plain), config.tls.nonEmpty))
      )
      secured <- config.tls.fold(
        Resource.pure[F, (Socket[F], SocketAddress[IpAddress] => F[Unit])](
          (plain, _ => Temporal[F].unit)
        )
      )(Tls.client(plain, address, _))
      (socket, verify) = secured
      transport <- Resource.eval(FrameTransport(socket, config.maxBodySize))
      mux       <- Multiplexer(
        transport,
        remote,
        config.requestTimeout,
        config.maxInFlight,
        config.maxOrphans,
        tap
      )
      negotiated <- Resource.eval(
        handshakeWithin(mux, transport, verify(remote), config).adaptError {
          case ConnectionClosed(_, Some(cause: javax.net.ssl.SSLException), _) =>
            TlsHandshakeFailed(remote, cause)
        }
      )
      _ <- Resource.eval(
        tap.emit(
          WireEvent.Ready(tap.connection, negotiated.version, negotiated.compression.map(_.name))
        )
      )
      _ <- heartbeatOf(mux, negotiated.version, config)
    yield ConnectionImpl(
      remote,
      negotiated.version,
      negotiated.supported,
      negotiated.compression,
      mux
    )

  /** The handshake, failing with [[RequestTimeout]] when it outlives `connectTimeout`. */
  private def handshakeWithin[F[_]: Temporal](
      mux: Multiplexer[F],
      transport: FrameTransport[F],
      verifyPeer: F[Unit],
      config: ConnectionConfig[F]
  ): F[Negotiated] =
    handshake(mux, transport, verifyPeer, config).timeoutTo(
      config.connectTimeout,
      Temporal[F].raiseError(RequestTimeout(mux.remote, config.connectTimeout))
    )

  /** The socket, connected within `timeout`. A connection that completes after the timeout is
    * closed again, so that nothing leaks.
    */
  private def connect[F[_]: Temporal: Network](
      address: SocketAddress[Host],
      timeout: FiniteDuration
  ): Resource[F, Socket[F]] =
    Resource
      .make(
        acquireWithin(
          // Requests leave in small writes as they are made; with Nagle on, each one waits for the
          // previous to be acknowledged, which costs throughput as soon as the network has latency.
          Network[F].connect(address, List(SocketOption.noDelay(true))).allocated,
          timeout,
          (late: (Socket[F], F[Unit])) => late._2,
          new java.util.concurrent.TimeoutException(
            s"connecting to $address took longer than $timeout"
          )
        )
      )(_._2)
      .map(_._1)

  /** Runs `acquire` for at most `timeout`. When the timer wins, an acquisition that completes
    * anyway is handed to `discard`, and `onTimeout` is raised.
    */
  private def acquireWithin[F[_]: Temporal, A](
      acquire: F[A],
      timeout: FiniteDuration,
      discard: A => F[Unit],
      onTimeout: Throwable
  ): F[A] =
    Temporal[F].racePair(acquire, Temporal[F].sleep(timeout)).flatMap {
      case Left((outcome, timer)) =>
        timer.cancel >> outcome.embed(Temporal[F].canceled >> Temporal[F].never[A])
      case Right((fiber, _)) =>
        fiber.cancel >> fiber.join.flatMap {
          case Outcome.Succeeded(late) => late.flatMap(discard)
          case _                       => Temporal[F].unit
        } >> Temporal[F].raiseError[A](onTimeout)
    }

  /** The address the socket reaches, as an IP address. */
  private def peerOf[F[_]: Temporal](socket: Socket[F]): F[SocketAddress[IpAddress]] =
    socket.peerAddress match
      case sa: SocketAddress[IpAddress @unchecked] => Temporal[F].pure(sa)
      case other                                   =>
        Temporal[F].raiseError(
          new IllegalStateException(s"the connection is not to an IP address: $other")
        )

  /** The local end of the socket, when it is an IP address. */
  private def localOf[F[_]](socket: Socket[F]): Option[SocketAddress[IpAddress]] =
    socket.address match
      case SocketAddress(ip: IpAddress, port) => Some(SocketAddress(ip, port))
      case _                                  => None

  /** The heartbeat fiber, when `heartbeatInterval` is set. */
  private def heartbeatOf[F[_]: Temporal](
      mux: Multiplexer[F],
      version: ProtocolVersion,
      config: ConnectionConfig[F]
  ): Resource[F, Unit] =
    config.heartbeatInterval match
      case Some(interval) =>
        heartbeat(mux, version, interval, config.requestTimeout).background.void
      case None => Resource.unit[F]

  /** Sends OPTIONS with `timeout` once nothing has been read for `interval`: it sleeps until the
    * last read is `interval` old, checks again (a frame may have arrived meanwhile), and pings only
    * then, so a dead connection is noticed `interval` after its last frame, not up to twice that. A
    * failed OPTIONS closes the connection with [[HeartbeatFailed]]. Ends when the connection
    * closes.
    */
  private def heartbeat[F[_]: Temporal](
      mux: Multiplexer[F],
      version: ProtocolVersion,
      interval: FiniteDuration,
      timeout: FiniteDuration
  ): F[Unit] =
    val ping: F[Boolean] =
      mux
        .heartbeat(version, timeout)
        .attempt
        .flatMap {
          case Right(_)    => Temporal[F].pure(true)
          case Left(cause) => mux.close(Some(HeartbeatFailed(mux.remote, cause))).as(false)
        }
    // after a ping the answer is the last read, so the next wait is a whole interval
    def loop: F[Unit] =
      (mux.lastReadAt, Temporal[F].monotonic).tupled.flatMap { (lastRead, now) =>
        val remaining = interval - (now - lastRead)
        if remaining > Duration.Zero then
          Temporal[F].race(mux.closed, Temporal[F].sleep(remaining)).flatMap {
            case Left(_)  => Temporal[F].unit
            case Right(_) => loop
          }
        else ping.ifM(loop, Temporal[F].unit)
      }
    loop

  /** OPTIONS in v4, answered with SUPPORTED. */
  private def supportedOptions[F[_]: Temporal](
      mux: Multiplexer[F]
  ): F[Map[String, List[String]]] =
    mux
      .exchange(Request.Options, V4)
      .map(_.message)
      .flatMap {
        case Response.Supported(options) => Temporal[F].pure(options)
        case other                       => unexpected(mux, other, "SUPPORTED")
      }

  /** STARTUP in `version`, answered with READY or AUTHENTICATE. */
  private def startup[F[_]: Temporal](
      mux: Multiplexer[F],
      version: ProtocolVersion,
      compression: Option[Compression],
      config: ConnectionConfig[F]
  ): F[Unit] =
    val options = Request.DefaultStartupOptions ++
      Map("DRIVER_NAME" -> config.driverName, "DRIVER_VERSION" -> config.driverVersion) ++
      compression.map(c => "COMPRESSION" -> c.name)
    mux
      .exchange(Request.Startup(options), version)
      .map(_.message)
      .flatMap {
        case Response.Ready                             => Temporal[F].unit
        case Response.Authenticate(serverAuthenticator) =>
          authenticate(mux, version, serverAuthenticator, config)
        case Response.Error(ErrorBody(ErrorKind.ProtocolError, message)) =>
          Temporal[F].raiseError[Unit](UnsupportedProtocolVersion(mux.remote, version, message))
        case other => unexpected(mux, other, "READY or AUTHENTICATE")
      }

  /** Runs the SASL exchange of [[Authenticator]]. Failures of the session, a server ERROR, and any
    * message other than a challenge or success fail with [[AuthenticationFailed]].
    */
  private def authenticate[F[_]: Temporal](
      mux: Multiplexer[F],
      version: ProtocolVersion,
      serverAuthenticator: String,
      config: ConnectionConfig[F]
  ): F[Unit] =
    config.authenticator match
      case None =>
        Temporal[F].raiseError[Unit](
          AuthenticationFailed(
            mux.remote,
            s"the server asks for $serverAuthenticator and no authenticator is configured"
          )
        )
      case Some(authenticator) =>
        guarded(mux.remote)(authenticator.session(serverAuthenticator)).flatMap { session =>
          guarded(mux.remote)(session.initialResponse).flatMap { token =>
            authRound(mux, version, session, Request.AuthResponse(token))
          }
        }

  /** Sends one AUTH_RESPONSE and reacts to the answer, until AUTH_SUCCESS or a failure. */
  private def authRound[F[_]: Temporal](
      mux: Multiplexer[F],
      version: ProtocolVersion,
      session: AuthSession[F],
      request: Request
  ): F[Unit] =
    mux
      .exchange(request, version)
      .map(_.message)
      .flatMap {
        case Response.AuthChallenge(challenge) =>
          guarded(mux.remote)(session.evaluateChallenge(challenge)).flatMap { token =>
            authRound(mux, version, session, Request.AuthResponse(token))
          }
        case Response.AuthSuccess(token) => guarded(mux.remote)(session.onSuccess(token))
        case Response.Error(error)       =>
          Temporal[F].raiseError[Unit](
            AuthenticationFailed(
              mux.remote,
              s"the server rejected authentication: ${error.message}"
            )
          )
        case other =>
          Temporal[F].raiseError[Unit](
            AuthenticationFailed(
              mux.remote,
              s"expected AUTH_CHALLENGE or AUTH_SUCCESS, got ${other.opcode}"
            )
          )
      }

  /** Turns any failure of the authenticator into [[AuthenticationFailed]]. */
  private def guarded[F[_]: Temporal, A](remote: SocketAddress[IpAddress])(fa: F[A]): F[A] =
    fa.handleErrorWith { cause =>
      val reason = Option(cause.getMessage).getOrElse(cause.getClass.getName)
      Temporal[F].raiseError[A](AuthenticationFailed(remote, reason))
    }

  /** A server answer that a handshake step cannot use: an ERROR becomes a [[CassandraError]], any
    * other message a protocol violation.
    */
  private def unexpected[F[_]: Temporal, A](
      mux: Multiplexer[F],
      response: Response,
      expected: String
  ): F[A] =
    response match
      case Response.Error(error) =>
        Temporal[F].raiseError[A](CassandraError(mux.remote, error, None))
      case other =>
        Temporal[F].raiseError[A](
          ProtocolException(Err(s"expected $expected, got ${other.opcode}"))
        )

  /** The statement text of a QUERY or PREPARE, which the error message shows. */
  private def statementOf(request: Request): Option[String] =
    request match
      case Request.Query(query, _)   => Some(query)
      case Request.Prepare(query, _) => Some(query)
      case _                         => None

  /** The connection over an established multiplexer. */
  private final case class ConnectionImpl[F[_]: Temporal](
      remote: SocketAddress[IpAddress],
      version: ProtocolVersion,
      supported: Map[String, List[String]],
      compression: Option[Compression],
      mux: Multiplexer[F]
  ) extends Connection[F]:
    def events: Stream[F, EventBody] = mux.events

    def eventSubscription: Resource[F, Stream[F, EventBody]] = mux.eventSubscription

    def send(request: Request, options: RequestOptions): F[FrameBody[Response]] =
      mux.exchange(request, version, options)

    def ask(request: Request, options: RequestOptions): F[Response] =
      askFrame(request, options).map(_.message)

    def askFrame(request: Request, options: RequestOptions): F[FrameBody[Response]] =
      send(request, options).flatMap { frame =>
        frame.message match
          case Response.Error(error) =>
            Temporal[F].raiseError(CassandraError(remote, error, statementOf(request)))
          case _ => Temporal[F].pure(frame)
      }

    def closed: F[Option[Throwable]] = mux.closed

    def inFlight: F[Int] = mux.inFlight
