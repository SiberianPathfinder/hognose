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

import cats.effect.{IO, Resource}
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.sdk.metrics.data.{MetricPoints, PointData}
import org.typelevel.otel4s.sdk.testkit.metrics.MetricsTestkit
import org.typelevel.otel4s.sdk.testkit.trace.TracesTestkit
import scodec.bits.ByteVector
import hognose.core.ConnectionConfig
import hognose.core.testkit.Received
import hognose.cql.*
import hognose.cql.codec.all.*
import hognose.protocol.ProtocolVersion.V4
import hognose.protocol.message.*
import hognose.protocol.types.DataType

import scala.concurrent.duration.*

/** The cluster attributes of [[Telemetry]] spans (coordinator id and data center, speculative
  * executions) and the pool metrics of every node, on a [[MockCluster]]. Do not edit to make an
  * implementation pass.
  */
class ClusterTelemetryGoldenSuite extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 60.seconds

  private val threeNodes = List(
    MockNodeSpec("dc1", "r1", Set(-6000000000000000000L)),
    MockNodeSpec("dc1", "r1", Set(-3000000000000000000L)),
    MockNodeSpec("dc1", "r1", Set(3000000000000000000L))
  )

  private val vColumn = ColumnSpec("ks", "t", "v", DataType.Int)

  /** Node 0 never answers; the others answer with their index. */
  private val node0Silent: (Int, Received) => IO[Option[Response]] = (node, received) =>
    received.request match
      case Request.Query("SELECT v FROM t", _) if node == 0 => IO.never
      case Request.Query("SELECT v FROM t", _)              =>
        IO.pure(
          Some(
            Response.Result(
              ResultBody.Rows(
                RowsMetadata(1, None, Some(List(vColumn))),
                Vector(Vector(Some(ByteVector.fromInt(node))))
              )
            )
          )
        )
      case _ => IO.pure(None)

  private def attributes(attrs: Attributes): Map[String, Any] =
    attrs.map(a => a.key.name -> a.value).toMap

  private val select = cql"SELECT v FROM t".query(int).withOptions(_.copy(idempotent = Some(true)))

  test("a speculative answer names its coordinator and counts the extra execution") {
    val resources =
      for
        traces    <- TracesTestkit.inMemory[IO]()
        metrics   <- MetricsTestkit.inMemory[IO]()
        telemetry <- Resource.eval(
          Telemetry.fromProviders(traces.tracerProvider, metrics.meterProvider)
        )
        mock    <- MockCluster.resource(threeNodes)(node0Silent)
        session <- Session.cluster[IO](
          List(mock.servers(0).address),
          SessionConfig[IO](
            connection = ConnectionConfig[IO](
              protocolVersion = Some(V4),
              connectTimeout = 2.seconds,
              requestTimeout = 2.seconds,
              heartbeatInterval = None
            ),
            telemetry = Some(telemetry)
          ),
          ClusterConfig(
            addressTranslator = mock.translator,
            reconnection = Backoff(100.millis, 1.second),
            speculativeExecution = SpeculativeExecution.Constant(200.millis, 2)
          )
        )
      yield (traces, metrics, mock, session)

    resources
      .use { (traces, metrics, mock, session) =>
        for
          v      <- session.unique(select)(Void)
          spans  <- traces.finishedSpans
          points <- metrics.collectMetrics.map { all =>
            all
              .filter(_.name == "db.client.connection.count")
              .flatMap(_.data match
                case sum: MetricPoints.Sum =>
                  sum.points.toVector.collect { case p: PointData.LongNumber =>
                    attributes(p.attributes) -> p.value
                  }
                case _ => Vector.empty)
          }
        yield
          assertEquals(v, 1)
          val span  = spans.find(_.name == "SELECT").getOrElse(fail(s"no SELECT span in $spans"))
          val attrs = attributes(span.attributes.elements)
          assertEquals(attrs.get("cassandra.coordinator.id"), Some(mock.hostIds(1).toString))
          assertEquals(attrs.get("cassandra.coordinator.dc"), Some("dc1"))
          assertEquals(attrs.get("cassandra.speculative_execution.count"), Some(1L))
          assertEquals(attrs.get("server.port"), Some(mock.servers(1).address.port.value.toLong))
          // one connection per node, none of them busy: the cancelled execution is an orphan
          val byPool = points
            .groupMapReduce(_._1.get("db.client.connection.pool.name"))(_._2)(_ + _)
          assertEquals(
            byPool,
            mock.servers.map(s => Option[Any](s.address.toString) -> 1L).toMap
          )
          assert(
            points.forall((a, value) =>
              a.get("db.client.connection.state") != Some("used") || value == 0L
            ),
            points
          )
      }
      .timeout(45.seconds)
  }
