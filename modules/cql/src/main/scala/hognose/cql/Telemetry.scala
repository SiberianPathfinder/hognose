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

import cats.Monad
import cats.effect.{Ref, Resource, Temporal}
import cats.syntax.all.*
import com.comcast.ip4s.{IpAddress, SocketAddress}
import fs2.Stream
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.{BucketBoundaries, Histogram, Meter, MeterProvider}
import org.typelevel.otel4s.trace.{SpanFinalizer, SpanKind, StatusCode, Tracer, TracerProvider}
import hognose.core.{CassandraError, Connection, WireText}
import hognose.protocol.{Consistency, ProtocolVersion}
import hognose.protocol.message.{EventBody, EventType, Request, Response}

/** OpenTelemetry instrumentation of a session, following the database client semantic conventions
  * (v1.37).
  *
  * '''Spans.''' One `CLIENT` span per request: a page, a command, a batch, a PREPARE. Retries and
  * speculative executions happen inside it. The name is `{db.operation.name} {db.namespace}` (the
  * operation alone without a keyspace), where the operation is the first word of the statement,
  * `BATCH` or `PREPARE`, and the namespace the keyspace of the routing key or else the session's.
  * Attributes: `db.system.name` (`cassandra`), `db.operation.name`, `db.namespace`, `db.query.text`
  * (with `captureQueryText`; the text has bind markers, but `#$` interpolation can put literals in
  * it, though never the password of a role), `cassandra.consistency.level`, `cassandra.page.size`,
  * `cassandra.query.idempotent`; once answered `server.address` and `server.port` of the
  * coordinator, in a cluster also `cassandra.coordinator.id`, `cassandra.coordinator.dc` and
  * `cassandra.speculative_execution.count`, and `cassandra.trace.id` when traced. Each server
  * warning is a `cassandra.warning` event. A failure sets the status to Error and records the
  * exception, with `error.type`; a server ERROR also sets `db.response.status_code` (`0x2200`) and
  * the address of the node that sent it.
  *
  * '''Metrics.'''
  *   - `db.client.operation.duration` (histogram, seconds): every request, with the span's
  *     attributes except the text, consistency, page size and idempotence.
  *   - `db.client.connection.count` (observable): open connections by pool
  *     (`db.client.connection.pool.name`, the node's address) and `db.client.connection.state`,
  *     `used` while requests are in flight on the connection and `idle` otherwise.
  *   - `db.client.connection.pending_requests` (observable): requests in flight by pool.
  *
  * @param tracer
  *   e.g. `otel.tracerProvider.get("hognose")`, or see [[Telemetry.fromProviders]].
  * @param meter
  *   e.g. `otel.meterProvider.get("hognose")`.
  * @param captureQueryText
  *   whether spans carry `db.query.text`. When off, the messages of exceptions and server warnings,
  *   which can quote the statement, are left out too; exceptions keep their type.
  */
final case class Telemetry[F[_]](
    tracer: Tracer[F],
    meter: Meter[F],
    captureQueryText: Boolean = true
)

object Telemetry:

  /** The instrumentation scope of the tracer and meter. */
  val ScopeName: String = "hognose"

  /** A tracer and a meter of scope [[ScopeName]] from the providers. */
  def fromProviders[F[_]: Monad](
      tracers: TracerProvider[F],
      meters: MeterProvider[F],
      captureQueryText: Boolean = true
  ): F[Telemetry[F]] =
    (tracers.get(ScopeName), meters.get(ScopeName)).mapN(Telemetry(_, _, captureQueryText))

  /** `executor` with spans and the duration histogram, and the observable pool metrics for as long
    * as the resource is held.
    */
  private[cql] def instrument[F[_]: Temporal](
      telemetry: Telemetry[F],
      executor: Executor[F],
      keyspace: F[Option[String]]
  ): Resource[F, Executor[F]] =
    for
      duration <- Resource.eval(
        telemetry.meter
          .histogram[Double]("db.client.operation.duration")
          .withUnit("s")
          .withDescription("Duration of database client operations.")
          .withExplicitBucketBoundaries(
            BucketBoundaries(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0)
          )
          .create
      )
      _ <- observePools(telemetry.meter, executor.pools)
    yield new InstrumentedExecutor(executor, telemetry, keyspace, duration)

  /** The connection count and pending requests of every pool, on each collection. */
  private def observePools[F[_]: Temporal](
      meter: Meter[F],
      pools: F[List[(String, List[Connection[F]])]]
  ): Resource[F, Unit] =
    meter.batchCallback.of(
      meter
        .observableUpDownCounter[Long]("db.client.connection.count")
        .withUnit("{connection}")
        .withDescription("The number of connections that are currently in the state described.")
        .createObserver,
      meter
        .observableUpDownCounter[Long]("db.client.connection.pending_requests")
        .withUnit("{request}")
        .withDescription("The number of requests in flight on the connections of a pool.")
        .createObserver
    ) { (count, pending) =>
      pools.flatMap(_.traverse_ { (name, connections) =>
        connections.traverse(_.inFlight).flatMap { inFlight =>
          val pool = List(System, Attribute("db.client.connection.pool.name", name))
          val used = inFlight.count(_ > 0).toLong
          count.record(used, (pool :+ Attribute("db.client.connection.state", "used"))*) *>
            count.record(
              inFlight.size.toLong - used,
              (pool :+ Attribute("db.client.connection.state", "idle"))*
            ) *>
            pending.record(inFlight.map(_.toLong).sum, pool*)
        }
      })
    }

  private[cql] val System: Attribute[String] = Attribute("db.system.name", "cassandra")

  /** The first word of a statement in upper case, as `db.operation.name`. */
  private[cql] def operationOf(statement: String): String =
    statement.trim.takeWhile(_.isLetter).toUpperCase match
      case ""   => "CQL"
      case word => word

  /** `LocalQuorum` as `local_quorum`, as `cassandra.consistency.level` spells it. */
  private[cql] def consistencyName(consistency: Consistency): String =
    consistency.toString.replaceAll("([a-z])([A-Z])", "$1_$2").toLowerCase

/** Runs every request of `underlying` in a span and records its duration; see [[Telemetry]]. */
private final class InstrumentedExecutor[F[_]](
    underlying: Executor[F],
    telemetry: Telemetry[F],
    keyspace: F[Option[String]],
    duration: Histogram[F, Double]
)(using F: Temporal[F])
    extends Executor[F]:
  import Telemetry.{consistencyName, operationOf, System}

  def version: ProtocolVersion = underlying.version

  def run(exchange: Exchange[F]): F[Executed] =
    (exchange.build, exchange.routing.map(_.keyspace).fold(keyspace)(k => F.pure(Some(k))))
      .flatMapN { (request, namespace) =>
        val operation = request match
          case _: Request.Batch => "BATCH"
          case _                => operationOf(exchange.statement)
        // the first attempt sends the request built here; later ones build their own, as the
        // statement may have been prepared again
        Ref[F].of(F.pure(request)).flatMap { next =>
          val once = exchange.copy(build = next.getAndSet(exchange.build).flatten)
          observed(operation, namespace, exchange.statement, requestAttributes(request, exchange))(
            underlying.run(once)
          )(answered)
        }
      }

  def prepare(sql: String): F[Response] =
    keyspace.flatMap { namespace =>
      observed("PREPARE", namespace, sql, Nil)(underlying.prepare(sql))(_ => Nil)
    }

  def events(types: Set[EventType]): Stream[F, EventBody] = underlying.events(types)

  def keyspaceChanged(name: String): F[Unit] = underlying.keyspaceChanged(name)

  def pools: F[List[(String, List[Connection[F]])]] = underlying.pools

  /** How a failure ends the span. Messages of exceptions quote the statement, so without
    * `captureQueryText` only the type is recorded.
    */
  private val finalization: SpanFinalizer.Strategy =
    val typeOnly: SpanFinalizer.Strategy = { case Resource.ExitCase.Errored(error) =>
      SpanFinalizer.multiple(
        SpanFinalizer.addEvent("exception", Attribute("exception.type", error.getClass.getName)),
        SpanFinalizer.setStatus(StatusCode.Error)
      )
    }
    if telemetry.captureQueryText then SpanFinalizer.Strategy.reportAbnormal
    else typeOnly.orElse(SpanFinalizer.Strategy.reportAbnormal)

  /** Runs `fa` in a span, adds the attributes of its result (or failure), and records its duration.
    */
  private def observed[A](
      operation: String,
      namespace: Option[String],
      text: String,
      extra: List[Attribute[?]]
  )(fa: F[A])(after: A => List[Attribute[?]]): F[A] =
    val common = List(System, Attribute("db.operation.name", operation)) ++
      namespace.map(Attribute("db.namespace", _)).toList
    val query =
      if telemetry.captureQueryText then
        List(Attribute("db.query.text", WireText.withoutPasswords(text)))
      else Nil
    val name = namespace.fold(operation)(ns => s"$operation $ns")
    for
      start   <- F.monotonic
      outcome <- telemetry.tracer
        .spanBuilder(name)
        .withSpanKind(SpanKind.Client)
        .addAttributes(common ++ query ++ extra)
        .withFinalizationStrategy(finalization)
        .build
        .use { span =>
          // the failure reaches the span, which records it and sets the status to Error
          fa.flatTap { a =>
            span.addAttributes(after(a)) *> warningsOf(a).traverse_ { warning =>
              val message = Option.when(telemetry.captureQueryText)(
                Attribute("cassandra.warning.message", warning)
              )
              span.addEvent("cassandra.warning", message.toList)
            }
          }.onError { case error => span.addAttributes(failed(error)) }
        }
        .attempt
      end <- F.monotonic
      measured = outcome.fold(failed, a => serverOf(a))
      _ <- duration.record((end - start).toNanos.toDouble / 1e9, (common ++ measured)*)
      a <- F.fromEither(outcome)
    yield a

  /** The consistency, page size and idempotence of a request. */
  private def requestAttributes(request: Request, exchange: Exchange[F]): List[Attribute[?]] =
    val (consistency, pageSize) = request match
      case Request.Query(_, params)      => (Some(params.consistency), params.pageSize)
      case Request.Execute(_, _, params) => (Some(params.consistency), params.pageSize)
      case batch: Request.Batch          => (Some(batch.consistency), None)
      case _                             => (None, None)
    consistency.map(c => Attribute("cassandra.consistency.level", consistencyName(c))).toList ++
      pageSize.map(size => Attribute("cassandra.page.size", size.toLong)).toList :+
      Attribute("cassandra.query.idempotent", exchange.idempotent)

  /** What the answer of a request tells: coordinator, tracing id, speculative executions. */
  private def answered(executed: Executed): List[Attribute[?]] =
    serverOf(executed) ++
      executed.node.toList.flatMap { node =>
        List(
          Attribute("cassandra.coordinator.id", node.hostId.toString),
          Attribute("cassandra.coordinator.dc", node.datacenter),
          Attribute(
            "cassandra.speculative_execution.count",
            executed.speculativeExecutions.toLong
          )
        )
      } ++
      executed.info.tracingId.map(id => Attribute("cassandra.trace.id", id.toString)).toList

  private def serverOf[A](a: A): List[Attribute[?]] = a match
    case executed: Executed => server(executed.info.coordinator)
    case _                  => Nil

  private def warningsOf[A](a: A): List[String] = a match
    case executed: Executed => executed.info.warnings
    case _                  => Nil

  private def server(address: SocketAddress[IpAddress]): List[Attribute[?]] =
    List(
      Attribute("server.address", address.host.toString),
      Attribute("server.port", address.port.value.toLong)
    )

  /** `error.type`, and for a server ERROR its code and the node that sent it. */
  private def failed(error: Throwable): List[Attribute[?]] = error match
    case e: CassandraError =>
      val code = f"0x${e.kind.code}%04x"
      List(Attribute("error.type", code), Attribute("db.response.status_code", code)) ++
        server(e.remote)
    case other => List(Attribute("error.type", other.getClass.getName))
