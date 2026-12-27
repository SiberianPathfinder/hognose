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

import cats.effect.{IO, Ref}
import cats.syntax.all.*
import com.comcast.ip4s.*
import scodec.bits.*
import hognose.core.{CassandraError, ConnectionConfig, RequestTimeout}
import hognose.core.testkit.Received
import hognose.cql.*
import hognose.cql.codec.all.*
import hognose.protocol.Consistency
import hognose.protocol.ProtocolVersion
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.message.*
import hognose.protocol.types.DataType

import scala.concurrent.duration.*

/** A session over a [[MockCluster]] of three nodes: discovery, query plans, retries, Unprepared on
  * one node, speculative execution, schema agreement, keyspaces, events and the control connection.
  * Do not edit to make an implementation pass.
  */
class ClusterGoldenSuite extends munit.CatsEffectSuite:

  override val munitIOTimeout: Duration = 60.seconds

  private val fixedTimestamps: TimestampGenerator[IO] = new TimestampGenerator[IO]:
    def next: IO[Option[Long]] = IO.pure(Some(42L))

  private def sessionConfig(
      keyspace: Option[String] = None,
      version: Option[ProtocolVersion] = Some(V4)
  ): SessionConfig[IO] =
    SessionConfig[IO](
      connection = ConnectionConfig[IO](
        protocolVersion = version,
        connectTimeout = 2.seconds,
        requestTimeout = 2.seconds,
        heartbeatInterval = None
      ),
      keyspace = keyspace,
      timestampGenerator = Some(fixedTimestamps)
    )

  /** Node 0 owns (.., -6e18], node 1 (-6e18, -3e18], node 2 (-3e18, 3e18], node 0 again after. */
  private val threeNodes = List(
    MockNodeSpec("dc1", "r1", Set(-6000000000000000000L)),
    MockNodeSpec("dc1", "r1", Set(-3000000000000000000L)),
    MockNodeSpec("dc1", "r1", Set(3000000000000000000L))
  )

  private val simpleKeyspace =
    Map(
      "ks" -> Map(
        "class"              -> "org.apache.cassandra.locator.SimpleStrategy",
        "replication_factor" -> "1"
      )
    )

  private def withCluster[A](
      tune: ClusterConfig => ClusterConfig = identity,
      keyspace: Option[String] = None,
      specs: List[MockNodeSpec] = threeNodes,
      before: MockCluster => IO[Unit] = _ => IO.unit,
      version: Option[ProtocolVersion] = Some(V4)
  )(handler: (Int, Received) => IO[Option[Response]])(
      test: (MockCluster, Session[IO]) => IO[A]
  ): IO[A] =
    MockCluster
      .resource(specs, simpleKeyspace)(handler)
      .evalTap(before)
      .flatMap { mock =>
        val config = tune(
          ClusterConfig(
            addressTranslator = mock.translator,
            reconnection = Backoff(100.millis, 1.second),
            schemaAgreementInterval = 50.millis,
            schemaAgreementTimeout = 2.seconds
          )
        )
        Session
          .cluster[IO](List(mock.servers(0).address), sessionConfig(keyspace, version), config)
          .map(session => (mock, session))
      }
      .use(test.tupled)
      .timeout(45.seconds)

  private val vColumn = ColumnSpec("ks", "t", "v", DataType.Int)

  /** One row with one int column `v`. */
  private def intRow(v: Int): Response =
    Response.Result(
      ResultBody.Rows(
        RowsMetadata(1, None, Some(List(vColumn))),
        Vector(Vector(Some(ByteVector.fromInt(v))))
      )
    )

  private def error(kind: ErrorKind): Response = Response.Error(ErrorBody(kind, "mock error"))

  private val selectV: Query[Void, Int] = cql"SELECT v FROM t".query(int)

  private val idempotentSelectV: Query[Void, Int] =
    selectV.withOptions(_.copy(idempotent = Some(true)))

  /** Every node answers `SELECT v FROM t` with its own index. */
  private val answerWithNode: (Int, Received) => IO[Option[Response]] = (node, received) =>
    received.request match
      case Request.Query("SELECT v FROM t", _) => IO.pure(Some(intRow(node)))
      case _                                   => IO.pure(None)

  private def queriesOf(seen: Vector[Seen], sql: String): Vector[Int] =
    seen.collect { case Seen(node, _, Request.Query(`sql`, _)) => node }

  test("statements go to the nodes in turn"):
    withCluster()(answerWithNode) { (_, session) =>
      List.fill(6)(session.unique(selectV)(Void)).sequence
    }.assertEquals(List(0, 1, 2, 0, 1, 2))

  test("every node gets a pool and the control connection reads the cluster from node 0"):
    withCluster()(answerWithNode) { (mock, _) =>
      (mock.peers.get, mock.systemLog).tupled.map { (peers, system) =>
        assertEquals(peers.map(_._1).sorted, Vector(0, 0, 1, 2))
        assertEquals(
          system,
          Vector(
            0 -> "SELECT * FROM system.local",
            0 -> "SELECT * FROM system.peers_v2",
            0 -> "SELECT keyspace_name, replication FROM system_schema.keyspaces"
          )
        )
      }
    }

  test("an unknown contact point fails with NoNodeAvailable"):
    val config = ClusterConfig(reconnection = Backoff(100.millis, 1.second))
    Session
      .cluster[IO](List(SocketAddress(host"127.0.0.1", port"1")), sessionConfig(), config)
      .use(_ => IO.unit)
      .attempt
      .map {
        case Left(NoNodeAvailable("the control connection", List((address, _)))) =>
          assertEquals(address, SocketAddress(host"127.0.0.1", port"1"))
        case other => fail(s"expected NoNodeAvailable, got $other")
      }

  // Token awareness

  private val selectByKey: Query[Int, Int] = cql"SELECT v FROM ks.t WHERE k = $int".query(int)

  private val keyColumn = ColumnSpec("ks", "t", "k", DataType.Int)

  private val prepared: Response = Response.Result(
    ResultBody.Prepared(
      hex"01",
      None,
      PreparedMetadata(List(0), List(keyColumn)),
      RowsMetadata(1, None, Some(List(vColumn)))
    )
  )

  /** PREPARE of any statement gives id 01 with a partition key `k`; EXECUTE gives the node. */
  private val preparedByNode: (Int, Received) => IO[Option[Response]] = (node, received) =>
    received.request match
      case Request.Prepare(_, _)                      => IO.pure(Some(prepared))
      case Request.Execute(id, _, _) if id == hex"01" => IO.pure(Some(intRow(node)))
      case _                                          => IO.pure(None)

  test("prepared statements go to the replica of their partition key"):
    // token(1) = -4069959284402364209, token(42) = -7160136740246525330,
    // token(Int.MaxValue) = -765994672030311617, token(-1) = 7297452126230313552
    withCluster()(preparedByNode) { (_, session) =>
      List(1, 42, Int.MaxValue, -1, 1).traverse(k => session.unique(selectByKey)(k))
    }.assertEquals(List(1, 0, 2, 0, 1))

  test("a statement is prepared on every node, by default"):
    withCluster()(preparedByNode) { (mock, session) =>
      // the other nodes prepare it in the background
      session.unique(selectByKey)(1) *> IO.sleep(300.millis) *> mock.requests.map { seen =>
        val prepares = seen.collect { case Seen(node, _, Request.Prepare(_, _)) => node }
        assertEquals(prepares.sorted, Vector(0, 1, 2))
      }
    }

  test("a node that does not answer PREPARE does not hold back a new statement"):
    withCluster() { (node, received) =>
      received.request match
        case Request.Prepare(_, _) if node == 2 => IO.pure(None)
        case _                                  => preparedByNode(node, received)
    } { (_, session) =>
      session.unique(selectByKey)(1).timeout(1.second)
    }.assertEquals(1)

  test("Unprepared from a node prepares the statement again on that node only"):
    Ref[IO].of(0).flatMap { executions =>
      withCluster(_.copy(prepareOnAllNodes = false)) { (node, received) =>
        received.request match
          case Request.Prepare(_, _)    => IO.pure(Some(prepared))
          case Request.Execute(_, _, _) =>
            executions.getAndUpdate(_ + 1).map { n =>
              Some(if n == 0 then error(ErrorKind.Unprepared(hex"01")) else intRow(node))
            }
          case _ => IO.pure(None)
      } { (mock, session) =>
        // k = 1 lives on node 1; the PREPARE has no routing key and goes to node 0
        session.unique(selectByKey)(1).flatMap { v =>
          mock.requests.map { seen =>
            assertEquals(v, 1)
            assertEquals(
              seen.map(s => (s.node, s.request.opcode)),
              Vector(
                0 -> hognose.protocol.frame.Opcode.Prepare,
                1 -> hognose.protocol.frame.Opcode.Execute,
                1 -> hognose.protocol.frame.Opcode.Prepare,
                1 -> hognose.protocol.frame.Opcode.Execute
              )
            )
          }
        }
      }
    }

  test("a node that cannot prepare the statement again leaves it to the next node"):
    withCluster(_.copy(prepareOnAllNodes = false)) { (node, received) =>
      received.request match
        case Request.Prepare(_, _) if node == 1    => IO.pure(Some(error(ErrorKind.Overloaded)))
        case Request.Execute(_, _, _) if node == 1 =>
          IO.pure(Some(error(ErrorKind.Unprepared(hex"01"))))
        case _ => preparedByNode(node, received)
    } { (mock, session) =>
      // k = 1 lives on node 1; the statement is not idempotent
      session.unique(selectByKey)(1).flatMap { v =>
        mock.requests.map { seen =>
          assertNotEquals(v, 1)
          assertEquals(
            seen.map(s => (s.node == 1, s.request.opcode)).tail,
            Vector(
              true  -> hognose.protocol.frame.Opcode.Execute,
              true  -> hognose.protocol.frame.Opcode.Prepare,
              false -> hognose.protocol.frame.Opcode.Execute
            )
          )
        }
      }
    }

  // Retries

  test("Unavailable moves to the next node"):
    withCluster() { (node, received) =>
      received.request match
        case Request.Query("SELECT v FROM t", _) =>
          IO.pure(Some(if node == 0 then error(ErrorKind.Unavailable(Consistency.Quorum, 2, 1))
          else intRow(node)))
        case _ => IO.pure(None)
    } { (mock, session) =>
      (session.unique(selectV)(Void), mock.requests).tupled.map { (v, seen) =>
        assertEquals(v, 1)
        assertEquals(queriesOf(seen, "SELECT v FROM t"), Vector(0, 1))
      }
    }

  test("a read timeout with enough replicas is retried once on the same node"):
    Ref[IO].of(0).flatMap { count =>
      withCluster() { (node, received) =>
        received.request match
          case Request.Query("SELECT v FROM t", _) =>
            count.getAndUpdate(_ + 1).map { n =>
              Some(if n == 0 then error(ErrorKind.ReadTimeout(Consistency.Quorum, 2, 2, false))
              else intRow(node))
            }
          case _ => IO.pure(None)
      } { (mock, session) =>
        (session.unique(selectV)(Void), mock.requests).tupled.map { (v, seen) =>
          assertEquals(v, 0)
          assertEquals(queriesOf(seen, "SELECT v FROM t"), Vector(0, 0))
        }
      }
    }

  private val overloaded: (Int, Received) => IO[Option[Response]] = (_, received) =>
    received.request match
      case Request.Query("SELECT v FROM t", _) => IO.pure(Some(error(ErrorKind.Overloaded)))
      case _                                   => IO.pure(None)

  test("Overloaded is raised for a statement that is not idempotent"):
    withCluster()(overloaded) { (mock, session) =>
      (session.unique(selectV)(Void).attempt, mock.requests).tupled.map { (result, seen) =>
        assert(
          result.left.exists {
            case e: CassandraError => e.kind == ErrorKind.Overloaded
            case _                 => false
          },
          result
        )
        assertEquals(queriesOf(seen, "SELECT v FROM t"), Vector(0))
      }
    }

  test("an idempotent statement that every node fails raises NoNodeAvailable with each error"):
    withCluster()(overloaded) { (mock, session) =>
      session.unique(idempotentSelectV)(Void).attempt.map {
        case Left(e @ NoNodeAvailable("SELECT v FROM t", errors)) =>
          assertEquals(
            errors.map(_._1),
            List(
              mock.servers(0).address,
              mock.translator.translate(mock.advertised(1)),
              mock.translator.translate(mock.advertised(2))
            )
          )
          assert(errors.forall {
            case (_, c: CassandraError) => c.kind == ErrorKind.Overloaded
            case _                      => false
          })
          val first = s"Overloaded from 127.0.0.1:${mock.servers(0).address.port}: mock error"
          assertEquals(
            e.getMessage.linesIterator.take(3).toList,
            List(
              "No node could run: SELECT v FROM t",
              s"  ${mock.servers(0).address}: $first",
              "    statement: SELECT v FROM t"
            )
          )
          assertEquals(e.getMessage.linesIterator.size, 7)
        case other => fail(s"expected NoNodeAvailable, got $other")
      }
    }

  // Speculative execution

  /** Node 0 never answers; the others answer with their index. */
  private val node0Silent: (Int, Received) => IO[Option[Response]] = (node, received) =>
    received.request match
      case Request.Query("SELECT v FROM t", _) if node == 0 => IO.never
      case Request.Query("SELECT v FROM t", _)              => IO.pure(Some(intRow(node)))
      case _                                                => IO.pure(None)

  private val speculative: ClusterConfig => ClusterConfig =
    _.copy(speculativeExecution = SpeculativeExecution.Constant(200.millis, 2))

  test("an idempotent statement is sent to the next node after the speculative delay"):
    withCluster(speculative)(node0Silent) { (_, session) =>
      IO.monotonic.flatMap { start =>
        session.unique(idempotentSelectV)(Void).flatMap { v =>
          IO.monotonic.map { end =>
            assertEquals(v, 1)
            assert(end - start >= 200.millis, end - start)
            assert(end - start < 2.seconds, end - start)
          }
        }
      }
    }

  test("an error the retry policy rethrows ends a speculative statement at once"):
    val invalid: (Int, Received) => IO[Option[Response]] = (_, received) =>
      received.request match
        case Request.Query("SELECT v FROM t", _) => IO.pure(Some(error(ErrorKind.Invalid)))
        case _                                   => IO.pure(None)
    withCluster(_.copy(speculativeExecution = SpeculativeExecution.Constant(1.second, 3)))(
      invalid
    ) { (mock, session) =>
      IO.monotonic.flatMap { start =>
        (session.unique(idempotentSelectV)(Void).attempt, IO.monotonic, mock.requests).tupled.map {
          (result, end, seen) =>
            assert(
              result.left.exists {
                case e: CassandraError => e.kind == ErrorKind.Invalid
                case _                 => false
              },
              result
            )
            assertEquals(queriesOf(seen, "SELECT v FROM t").size, 1)
            assert(end - start < 1.second, end - start)
        }
      }
    }

  test("a statement that is not idempotent never speculates"):
    withCluster(speculative)(node0Silent) { (mock, session) =>
      (session.unique(selectV)(Void).attempt, mock.requests).tupled.map { (result, seen) =>
        assert(result.left.exists(_.isInstanceOf[RequestTimeout]), result)
        assertEquals(queriesOf(seen, "SELECT v FROM t"), Vector(0))
      }
    }

  // Schema agreement

  private val createTable = cql"CREATE TABLE ks.t2 (k int PRIMARY KEY)".command

  private val schemaChanged = Response.Result(
    ResultBody.SchemaChanged(SchemaChange(ChangeType.Created, SchemaTarget.Table("ks", "t2")))
  )

  test("a schema change returns once every node reports the same schema version"):
    withCluster() { (_, received) =>
      received.request match
        case Request.Query("CREATE TABLE ks.t2 (k int PRIMARY KEY)", _) =>
          IO.pure(Some(schemaChanged))
        case _ => IO.pure(None)
    } { (mock, session) =>
      for
        _     <- mock.setSchema(2, MockCluster.SchemaB)
        _     <- (IO.sleep(400.millis) *> mock.setSchema(2, MockCluster.SchemaA)).start
        start <- IO.monotonic
        _     <- session.execute(createTable)(Void)
        end   <- IO.monotonic
      yield
        assert(end - start >= 400.millis, end - start)
        assert(end - start < 1500.millis, end - start)
    }

  test("schema agreement waits for the version of the node that ran the change"):
    // The change runs on node 1 (the second request), which reports version B at once; the
    // control node 0 and node 2 still report A, and the peers table still lists A for node 1, as
    // when the change has not reached them yet and gossip lags.
    withCluster() { (node, received) =>
      received.request match
        case Request.Query("SELECT v FROM t", _) => IO.pure(Some(intRow(node)))
        case Request.Query("CREATE TABLE ks.t2 (k int PRIMARY KEY)", _) =>
          IO.pure(Some(schemaChanged))
        case _ => IO.pure(None)
    } { (mock, session) =>
      for
        _ <- session.unique(selectV)(Void)
        _ <- mock.localSchemas(1).set(MockCluster.SchemaB)
        _ <- (IO.sleep(400.millis) *>
          (0 to 2).toList.traverse_(mock.setSchema(_, MockCluster.SchemaB))).start
        start <- IO.monotonic
        _     <- session.execute(createTable)(Void)
        end   <- IO.monotonic
        seen  <- mock.requests
      yield
        assertEquals(queriesOf(seen, "CREATE TABLE ks.t2 (k int PRIMARY KEY)"), Vector(1))
        assert(end - start >= 400.millis, end - start)
        assert(end - start < 1500.millis, end - start)
    }

  test("schema disagreement past the timeout is not an error"):
    withCluster(_.copy(schemaAgreementTimeout = 500.millis)) { (_, received) =>
      received.request match
        case Request.Query("CREATE TABLE ks.t2 (k int PRIMARY KEY)", _) =>
          IO.pure(Some(schemaChanged))
        case _ => IO.pure(None)
    } { (mock, session) =>
      for
        _     <- mock.setSchema(1, MockCluster.SchemaB)
        start <- IO.monotonic
        _     <- session.execute(createTable)(Void)
        end   <- IO.monotonic
      yield
        assert(end - start >= 500.millis, end - start)
        assert(end - start < 1500.millis, end - start)
    }

  /** How long `createTable` takes. */
  private def timeToCreate(session: Session[IO]): IO[FiniteDuration] =
    session.execute(createTable)(Void).timed.map(_._1)

  private val createsTable: (Int, Received) => IO[Option[Response]] = (_, received) =>
    received.request match
      case Request.Query("CREATE TABLE ks.t2 (k int PRIMARY KEY)", _) =>
        IO.pure(Some(schemaChanged))
      case _ => IO.pure(None)

  test("schema agreement waits for the nodes of other data centers, unless they are down"):
    val remote = threeNodes.updated(2, threeNodes(2).copy(datacenter = "dc2"))
    withCluster(specs = remote)(createsTable) { (mock, session) =>
      for
        _       <- mock.setSchema(2, MockCluster.SchemaB)
        _       <- (IO.sleep(400.millis) *> mock.setSchema(2, MockCluster.SchemaA)).start
        waited  <- timeToCreate(session)
        _       <- mock.setSchema(2, MockCluster.SchemaB)
        control <- mock.peers.get.map(_.collectFirst { case (0, peer) => peer }.get)
        _       <- control.sendEvent(
          EventBody.StatusChange(StatusChangeType.Down, mock.advertised(2)),
          V4
        )
        _    <- IO.sleep(200.millis)
        down <- timeToCreate(session)
      yield
        assert(waited >= 400.millis && waited < 1500.millis, waited)
        assert(down < 400.millis, down)
    }

  test("slow answers do not hold a schema change past the timeout"):
    withCluster(_.copy(schemaAgreementTimeout = 500.millis))(createsTable) { (mock, session) =>
      mock.slowPeers.set(10.seconds) *> timeToCreate(session).map { took =>
        assert(took >= 500.millis && took < 1500.millis, took)
      }
    }

  // Rolling upgrades

  test("a cluster with nodes older than 4.0 is served in v4, one without in v5"):
    val upgraded = threeNodes.map(_.copy(versions = List(V4, V5)))
    val mixed    = upgraded.updated(
      2,
      threeNodes(2).copy(release = "3.11.17", peersV2 = false)
    )
    List(upgraded -> V5, mixed -> V4).traverse_ { (specs, expected) =>
      withCluster(specs = specs, version = None)(answerWithNode) { (_, session) =>
        List.fill(6)(session.unique(selectV)(Void)).sequence.map { values =>
          assertEquals(session.version, expected)
          assertEquals(values.toSet, Set(0, 1, 2))
        }
      }
    }

  test("a node without peers_v2 can take over the control connection"):
    val mixed  = threeNodes.updated(1, threeNodes(1).copy(release = "3.11.17", peersV2 = false))
    val slowly =
      (config: ClusterConfig) => config.copy(reconnection = Backoff(5.seconds, 5.seconds))
    withCluster(slowly, specs = mixed)(answerWithNode) { (mock, session) =>
      for
        // node 0 leaves; node 2 has already left, so node 1 lists no peers
        _     <- mock.hostAt.set(Vector(None, Some(1), None))
        peers <- mock.peers.get
        // its pool goes down first, so that the control connection moves to node 1
        _ <- peers.reverse
          .collect { case (0, peer) => peer }
          .traverse_(_.close *> IO.sleep(100.millis))
        _     <- IO.sleep(1.second)
        log   <- mock.systemLog
        value <- session.unique(selectV)(Void)
      yield
        assert(log.contains(1 -> "SELECT * FROM system.peers"), log)
        assertEquals(value, 1)
    }

  // Keyspaces

  test("every connection switches to the session's keyspace before its first request"):
    withCluster(keyspace = Some("ks")) { (node, received) =>
      received.request match
        case Request.Query("USE ks", _) =>
          IO.pure(Some(Response.Result(ResultBody.SetKeyspace("ks"))))
        case Request.Query("SELECT v FROM t", _) => IO.pure(Some(intRow(node)))
        case _                                   => IO.pure(None)
    } { (mock, session) =>
      List.fill(3)(session.unique(selectV)(Void)).sequence *> mock.requests.map { seen =>
        val texts = seen.collect { case Seen(node, _, Request.Query(sql, _)) => node -> sql }
        // USE ks runs on node 0 (counter 0); the next three requests go to nodes 1, 2, 0
        assertEquals(texts.head, 0 -> "USE ks")
        List(1, 2).foreach { node =>
          assertEquals(
            texts.filter(_._1 == node).map(_._2),
            Vector("USE \"ks\"", "SELECT v FROM t"),
            s"node $node"
          )
        }
      }
    }

  // Events and the control connection

  test("events of the control connection reach the session, filtered by type"):
    withCluster()(answerWithNode) { (mock, session) =>
      val schemaEvent =
        EventBody.SchemaChanged(SchemaChange(ChangeType.Updated, SchemaTarget.Table("ks", "t")))
      for
        fiber   <- session.events(Set(EventType.SchemaChange)).take(1).compile.toList.start
        _       <- IO.sleep(200.millis)
        control <- mock.peers.get.map(_.collectFirst { case (0, peer) => peer }.get)
        _       <- control.sendEvent(
          EventBody.StatusChange(StatusChangeType.Down, mock.advertised(1)),
          V4
        )
        _   <- control.sendEvent(schemaEvent, V4)
        got <- fiber.joinWithNever
      yield assertEquals(got, List(schemaEvent))
    }

  test("a topology change reads the peers again"):
    withCluster()(answerWithNode) { (mock, _) =>
      for
        control <- mock.peers.get.map(_.collectFirst { case (0, peer) => peer }.get)
        _       <- control.sendEvent(
          EventBody.TopologyChange(TopologyChangeType.NewNode, mock.advertised(2)),
          V4
        )
        _      <- IO.sleep(300.millis)
        system <- mock.systemLog
      yield assertEquals(system.count(_._2 == "SELECT * FROM system.peers_v2"), 2)
    }

  test("a topology change is read again after a failed read"):
    withCluster()(answerWithNode) { (mock, session) =>
      for
        _       <- mock.failingPeers.set(1)
        _       <- mock.hostAt.set(Vector(Some(0), Some(1), None))
        control <- mock.peers.get.map(_.collectFirst { case (0, peer) => peer }.get)
        _       <- control.sendEvent(
          EventBody.TopologyChange(TopologyChangeType.RemovedNode, mock.advertised(2)),
          V4
        )
        _      <- IO.sleep(600.millis)
        values <- List.fill(4)(session.unique(selectV)(Void)).sequence
      yield assertEquals(values.toSet, Set(0, 1))
    }

  test("a node that comes back at another address is served there"):
    val fourNodes = threeNodes :+ MockNodeSpec("dc1", "r1", Set(5000000000000000000L))
    withCluster(
      specs = fourNodes,
      before = _.hostAt.set(Vector(Some(0), Some(1), Some(2), None))
    )(answerWithNode) { (mock, session) =>
      for
        // node 2 restarts on server 3: same host id, new address
        _       <- mock.hostAt.set(Vector(Some(0), Some(1), None, Some(2)))
        control <- mock.peers.get.map(_.collectFirst { case (0, peer) => peer }.get)
        _       <- control.sendEvent(
          EventBody.TopologyChange(TopologyChangeType.NewNode, mock.advertised(3)),
          V4
        )
        _      <- IO.sleep(500.millis)
        values <- List.fill(6)(session.unique(selectV)(Void)).sequence
      yield assertEquals(values.toSet, Set(0, 1, 3))
    }

  test("a closed control connection is replaced and the cluster read again"):
    withCluster()(answerWithNode) { (mock, session) =>
      for
        control <- mock.peers.get.map(_.collectFirst { case (0, peer) => peer }.get)
        _       <- control.close
        _       <- IO.sleep(500.millis)
        system  <- mock.systemLog
        values  <- List.fill(3)(session.unique(selectV)(Void)).sequence
      yield
        assertEquals(system.count(_._2 == "SELECT * FROM system.local"), 2)
        assertEquals(values.sorted, List(0, 1, 2))
    }

  test("a node whose connection closed is left out of plans until it reconnects"):
    withCluster(_.copy(reconnection = Backoff(5.seconds, 5.seconds)))(answerWithNode) {
      (mock, session) =>
        for
          peers <- mock.peers.get
          pool1 = peers.collectFirst { case (1, peer) => peer }.get
          _      <- pool1.close
          _      <- IO.sleep(200.millis)
          values <- List.fill(4)(session.unique(selectV)(Void)).sequence
        yield assertEquals(values.toSet, Set(0, 2))
    }
