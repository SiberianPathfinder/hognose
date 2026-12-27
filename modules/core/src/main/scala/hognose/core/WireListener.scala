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

import cats.{Applicative, MonadThrow}
import cats.syntax.all.*
import com.comcast.ip4s.{Host, IpAddress, SocketAddress}
import scodec.bits.ByteVector
import hognose.protocol.{ProtocolVersion, Value}
import hognose.protocol.frame.{FrameBody, Opcode}
import hognose.protocol.message.{
  BatchStatement,
  ErrorBody,
  ErrorKind,
  EventBody,
  QueryParameters,
  QueryValues,
  Request,
  Response,
  ResultBody
}

import java.util.Locale
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration.FiniteDuration

/** Receives what happens on a connection: its lifecycle and every frame it sends and receives, for
  * a log of the wire. Set it as [[ConnectionConfig.wire]]; see [[WireEvent]] for the events.
  *
  * Events are delivered on the connection's own fibers, the request's among them, so `event` should
  * be quick: hand the event to a queue rather than write a file in place. A failing `event` is
  * ignored; it never fails the connection.
  *
  * Secrets are never in an event: AUTH_RESPONSE and AUTH_CHALLENGE tokens (a SASL PLAIN response
  * holds the password) appear as their size only, and the literal of `PASSWORD = '...'` in a
  * statement as `'***'`. Bind values and the cells of rows appear as their sizes too, unless
  * [[values]] is true.
  */
trait WireListener[F[_]]:
  def event(event: WireEvent): F[Unit]

  /** Whether summaries show bind values (as hex). Off by default: they may hold personal data. */
  def values: Boolean = false

object WireListener:
  /** A listener calling `f` for every event. */
  def apply[F[_]](f: WireEvent => F[Unit], showValues: Boolean = false): WireListener[F] =
    new WireListener[F]:
      def event(event: WireEvent): F[Unit] = f(event)
      override def values: Boolean         = showValues

/** One thing that happened on a connection. `connection` numbers the connections of this JVM, so
  * the events of one connection can be told apart from those of another to the same node.
  */
enum WireEvent:

  /** A TCP connect to `target` starts. */
  case Connecting(connection: Long, target: SocketAddress[Host])

  /** The socket is connected; `tls` when it is wrapped in TLS (whose handshake comes next). */
  case Connected(
      connection: Long,
      remote: SocketAddress[IpAddress],
      local: Option[SocketAddress[IpAddress]],
      tls: Boolean
  )

  /** The handshake is done: the protocol version and compression agreed on. */
  case Ready(connection: Long, version: ProtocolVersion, compression: Option[String])

  /** Connecting or the handshake failed; the socket is closed. */
  case Failed(connection: Long, target: SocketAddress[Host], cause: Throwable)

  /** A request left on `stream`; `bytes` is the size of its body before compression. */
  case Sent(connection: Long, stream: Short, opcode: Opcode, bytes: Long, summary: String)

  /** The response to the request on `stream`, `elapsed` after it was sent. */
  case Received(
      connection: Long,
      stream: Short,
      opcode: Opcode,
      bytes: Long,
      elapsed: FiniteDuration,
      summary: String
  )

  /** A heartbeat OPTIONS was answered `elapsed` after it was sent. Heartbeats are not reported as
    * [[Sent]] and [[Received]]; one that fails is a [[TimedOut]] or a [[Closed]] with
    * [[HeartbeatFailed]].
    */
  case Heartbeat(connection: Long, elapsed: FiniteDuration)

  /** The request on `stream` got no response within `after`; its stream id waits for a late one. */
  case TimedOut(connection: Long, stream: Short, after: FiniteDuration)

  /** A response that came after its request timed out or was cancelled, and was dropped. */
  case Late(connection: Long, stream: Short, opcode: Opcode, bytes: Long)

  /** A server event (stream -1): topology, status or schema change. */
  case ServerEvent(connection: Long, summary: String)

  /** The connection closed: `None` when closed on purpose, else why. */
  case Closed(connection: Long, cause: Option[Throwable])

  /** The number of the connection the event happened on. */
  def connection: Long

  /** The event as one line of text, without a timestamp: `#3 → [12] QUERY 96 B: SELECT ...`. */
  def render: String = this match
    case Connecting(c, target)            => s"#$c connecting to $target"
    case Connected(c, remote, local, tls) =>
      val from = local.fold("")(l => s" from $l")
      s"#$c connected to $remote$from${if tls then " (TLS)" else ""}"
    case Ready(c, version, compression) =>
      s"#$c ready: protocol $version${compression.fold("")(name => s", $name compression")}"
    case Failed(c, target, cause) => s"#$c failed to connect to $target: ${WireText.cause(cause)}"
    case Sent(c, stream, opcode, bytes, summary) =>
      s"#$c → [$stream] ${WireText.name(opcode)} $bytes B${WireText.colon(summary)}"
    case Received(c, stream, opcode, bytes, elapsed, summary) =>
      val took = WireText.millis(elapsed)
      s"#$c ← [$stream] ${WireText.name(opcode)} $bytes B in $took${WireText.colon(summary)}"
    case Heartbeat(c, elapsed)      => s"#$c heartbeat in ${WireText.millis(elapsed)}"
    case TimedOut(c, stream, after) => s"#$c ✕ [$stream] no response in ${WireText.millis(after)}"
    case Late(c, stream, opcode, bytes) =>
      s"#$c ← [$stream] ${WireText.name(opcode)} $bytes B, late: dropped"
    case ServerEvent(c, summary) => s"#$c ← [-1] EVENT: $summary"
    case Closed(c, cause)        =>
      s"#$c closed${cause.fold("")(why => s": ${WireText.cause(why)}")}"

/** The text of requests and responses in [[WireEvent]]s. Statements are shown whole; secrets never
  * are, and values only when asked.
  */
private[hognose] object WireText:

  /** Statements longer than this are cut, with their full length noted. */
  val MaxStatement: Int = 2000

  def request(request: Request, values: Boolean): String = request match
    case Request.Startup(options) =>
      options.toList.sorted.map((k, v) => s"$k=$v").mkString("{", ", ", "}")
    case Request.AuthResponse(token)      => s"token ${secret(token)}"
    case Request.Options                  => ""
    case Request.Query(query, parameters) =>
      s"${statement(query)} ${WireText.parameters(parameters, values)}"
    case Request.Prepare(query, keyspace) =>
      statement(query) + keyspace.fold("")(ks => s" keyspace=$ks")
    case Request.Execute(id, _, parameters) =>
      s"id 0x${id.toHex} ${WireText.parameters(parameters, values)}"
    case Request.Batch(batchType, queries, consistency, _, _, _, _) =>
      val statements = queries.map { query =>
        val text = query.statement match
          case BatchStatement.Text(cql)    => statement(cql)
          case BatchStatement.Prepared(id) => s"id 0x${id.toHex}"
        s"$text ${valueList(query.values, values)}"
      }
      s"${name(batchType)} ${queries.size} statements, ${name(consistency)}: ${statements.mkString("; ")}"
    case Request.Register(events) => events.map(_.name).mkString(", ")

  def response(frame: FrameBody[Response]): String =
    val body = frame.message match
      case Response.Error(error) =>
        s"${name(error.kind)} (0x${error.kind.code.toHexString}): ${errorMessage(error)}"
      case Response.Ready              => ""
      case Response.Authenticate(cls)  => cls
      case Response.Supported(options) =>
        options.toList.sortBy(_._1).map((k, v) => s"$k=${v.mkString("[", ",", "]")}").mkString(" ")
      case Response.Result(result)       => WireText.result(result)
      case Response.Event(event)         => WireText.event(event)
      case Response.AuthChallenge(token) => s"token ${secret(token)}"
      case Response.AuthSuccess(token)   => s"token ${secret(token)}"
    val tracing  = frame.tracingId.fold("")(id => s" trace=$id")
    val warnings =
      if frame.warnings.isEmpty then "" else frame.warnings.mkString(" warnings=[", "; ", "]")
    body + tracing + warnings

  def event(event: EventBody): String = event match
    case EventBody.TopologyChange(change, node) => s"TOPOLOGY_CHANGE ${change.name} $node"
    case EventBody.StatusChange(change, node)   => s"STATUS_CHANGE ${change.name} $node"
    case EventBody.SchemaChanged(change)        =>
      s"SCHEMA_CHANGE ${change.changeType.name} ${change.target}"

  private def result(result: ResultBody): String = result match
    case ResultBody.Void                 => "Void"
    case ResultBody.Rows(metadata, rows) =>
      val more = if metadata.pagingState.nonEmpty then ", more pages" else ""
      s"Rows ${rows.size} × ${metadata.columnCount} columns$more"
    case ResultBody.SetKeyspace(keyspace)        => s"SetKeyspace $keyspace"
    case ResultBody.Prepared(id, _, metadata, _) =>
      s"Prepared 0x${id.toHex}, ${metadata.columns.size} bind markers"
    case ResultBody.SchemaChanged(change) =>
      s"SchemaChanged ${change.changeType.name} ${change.target}"

  private def parameters(parameters: QueryParameters, values: Boolean): String =
    val parts = List(
      Some(name(parameters.consistency)),
      parameters.serialConsistency.map(cl => s"serial=${name(cl)}"),
      parameters.pageSize.map(size => s"page=$size"),
      parameters.pagingState.map(state => s"from=${state.size} B"),
      parameters.keyspace.map(ks => s"keyspace=$ks"),
      Some(parameters.values match
        case QueryValues.Positional(list) => valueList(list, values)
        case QueryValues.Named(named)     =>
          named
            .map((name, value) => s"$name=${WireText.value(value, values)}")
            .mkString("(", ", ", ")"))
    )
    parts.flatten.filter(_.nonEmpty).mkString(" ")

  private def valueList(list: List[Value], values: Boolean): String =
    if list.isEmpty then "" else list.map(value(_, values)).mkString("(", ", ", ")")

  private def value(value: Value, values: Boolean): String = value match
    case Value.Present(bytes) => if values then s"0x${bytes.toHex}" else s"${bytes.size} B"
    case Value.Null           => "null"
    case Value.Unset          => "unset"

  private def secret(token: Option[ByteVector]): String =
    token.fold("none")(bytes => s"<${bytes.size} B hidden>")

  /** `PASSWORD = '...'` (also `HASHED PASSWORD`) in role statements and `PASSWORD '...'` in user
    * statements, with the literal in quotes or in `$$`; an unclosed one runs to the end of the
    * statement. The possessive loops keep long literals off the stack.
    */
  private val PasswordLiteral =
    "(?is)(\\bpassword\\s*=?\\s*)(?:'(?:[^']++|'')*+'?|\\$\\$.*?(?:\\$\\$|\\z))".r

  /** `cql` with the passwords of role and user statements as `'***'`, for logs and errors. */
  private[hognose] def withoutPasswords(cql: String): String =
    PasswordLiteral.replaceAllIn(cql, "$1'***'")

  private val PasswordWord = "(?i)\\bpassword\\b".r
  private val Position     = "^line \\d+:\\d+".r

  /** The server's message for an error of `statement`, without passwords. A SyntaxError quotes a
    * piece of the statement, cut anywhere, so a password in it cannot be told apart: when either
    * mentions one, only the position is kept.
    */
  private[hognose] def serverMessage(error: ErrorBody, statement: String): String =
    val quotes = error.kind == ErrorKind.SyntaxError &&
      List(statement, error.message).exists(PasswordWord.findFirstIn(_).nonEmpty)
    if quotes then positionOnly(error.message) else withoutPasswords(error.message)

  /** The message of an ERROR in the wire log, which does not know the statement: a SyntaxError is
    * always cut to its position.
    */
  private def errorMessage(error: ErrorBody): String =
    if error.kind == ErrorKind.SyntaxError then positionOnly(error.message)
    else withoutPasswords(error.message)

  private def positionOnly(message: String): String =
    Position.findFirstIn(message).fold("")(_ + " ") + "(message hidden, it may quote a password)"

  private def statement(cql: String): String =
    val flat = withoutPasswords(cql.replaceAll("\\s+", " ").trim)
    if flat.length <= MaxStatement then flat
    else s"${flat.take(MaxStatement)}… (${flat.length} chars)"

  /** The protocol's name of an enum case: `AuthResponse` is `AUTH_RESPONSE`, `LocalQuorum` is
    * `LOCAL_QUORUM`.
    */
  def name(value: Product): String =
    value.productPrefix.replaceAll("([a-z0-9])([A-Z])", "$1_$2").toUpperCase

  private[core] def colon(summary: String): String = if summary.isEmpty then "" else s": $summary"

  private[core] def cause(error: Throwable): String =
    Option(error.getMessage)
      .filter(_.nonEmpty)
      .fold(error.getClass.getName)(message => s"${error.getClass.getSimpleName}: $message")

  /** `1.50 ms` below 10 ms, `42 ms` above; always with a dot, whatever the default locale. */
  private[core] def millis(duration: FiniteDuration): String =
    val micros = duration.toMicros
    if micros < 10000 then String.format(Locale.ROOT, "%.2f ms", micros / 1000.0)
    else s"${duration.toMillis} ms"

/** The events of one connection, or nothing when no listener is set: summaries are built only for a
  * listener, and its failures are dropped.
  */
private[core] final class WireTap[F[_]](val connection: Long, listener: Option[WireListener[F]]):
  def enabled: Boolean = listener.nonEmpty

  def values: Boolean = listener.exists(_.values)

  def emit(event: => WireEvent)(using F: Applicative[F]): F[Unit] =
    listener match
      case Some(l) => l.event(event)
      case None    => F.unit

private[core] object WireTap:
  private val counter = new AtomicLong(0)

  /** A tap for a new connection, numbered when a listener is set. The number comes from a JVM-wide
    * counter, taken when the returned effect runs: connections only have `Temporal`, which cannot
    * suspend a side effect, so the increment happens in `map`, once per run.
    */
  def apply[F[_]](listener: Option[WireListener[F]])(using F: MonadThrow[F]): F[WireTap[F]] =
    listener match
      case None    => F.pure(new WireTap[F](0, None))
      case Some(l) =>
        F.unit.map(_ => counter.incrementAndGet()).map { id =>
          // called inside flatMap, so that an exception it throws is a failure of the effect
          val safe = WireListener[F](e => F.unit.flatMap(_ => l.event(e)).attempt.void, l.values)
          new WireTap[F](id, Some(safe))
        }

  /** A tap that delivers nothing. */
  def disabled[F[_]]: WireTap[F] = new WireTap[F](0, None)
