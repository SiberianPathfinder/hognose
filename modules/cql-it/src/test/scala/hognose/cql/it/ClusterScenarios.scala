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

package hognose.cql.it

import cats.effect.{IO, Ref}
import cats.syntax.all.*
import com.comcast.ip4s.*
import munit.{CatsEffectSuite, Location}
import org.testcontainers.containers.{GenericContainer, Network}
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName
import scodec.bits.ByteVector
import hognose.cql.*
import hognose.core.{CassandraError, ConnectionClosed, ConnectionConfig, RequestTimeout}
import hognose.protocol.message.{ErrorKind, WriteType}
import hognose.cql.cluster.{AddressTranslator, Backoff, Cluster, ClusterConfig}
import hognose.cql.codec.all.*
import hognose.protocol.{Consistency, ProtocolVersion}

import java.time.Duration as JavaDuration
import java.util.UUID
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Try, Using}

/** One node of the test cluster: dc1, with `rack`, seeded by `node1`. */
final class CassandraNode(image: String, name: String, rack: String, network: Network)
    extends GenericContainer[CassandraNode](DockerImageName.parse(image)):
  withNetwork(network)
  withNetworkAliases(name)
  withExposedPorts(9042)
  // a fixed port: Docker gives a restarted container another random one
  setPortBindings(java.util.List.of(s"${CassandraNode.freePort()}:9042"))
  withEnv(
    Map(
      "CASSANDRA_SEEDS"           -> "node1",
      "CASSANDRA_CLUSTER_NAME"    -> "it",
      "CASSANDRA_DC"              -> "dc1",
      "CASSANDRA_RACK"            -> rack,
      "CASSANDRA_ENDPOINT_SNITCH" -> "GossipingPropertyFileSnitch",
      "CASSANDRA_NUM_TOKENS"      -> "4",
      "MAX_HEAP_SIZE"             -> "512M",
      "HEAP_NEWSIZE"              -> "128M",
      "JVM_EXTRA_OPTS"            ->
        "-Dcassandra.skip_wait_for_gossip_to_settle=0 -Dcassandra.ring_delay_ms=1000"
    ).asJava
  )
  waitingFor(
    Wait.forLogMessage(".*Startup complete.*\\n", 1).withStartupTimeout(JavaDuration.ofMinutes(4))
  )

  /** Freezes the node: its connections stay open, and nothing answers on them. */
  def pause(): Unit = getDockerClient.pauseContainerCmd(getContainerId).exec(): Unit

  def unpause(): Unit = getDockerClient.unpauseContainerCmd(getContainerId).exec(): Unit

  /** Kills the node without a shutdown. */
  def crash(): Unit = getDockerClient.killContainerCmd(getContainerId).exec(): Unit

  def restart(): Unit = getDockerClient.startContainerCmd(getContainerId).exec(): Unit

  /** The address the node advertises inside the Docker network. */
  def advertised: SocketAddress[IpAddress] =
    val ip = getContainerInfo.getNetworkSettings.getNetworks.asScala.values.head.getIpAddress
    SocketAddress(IpAddress.fromString(ip).getOrElse(ip"0.0.0.0"), port"9042")

  /** The address the tests reach the node at. */
  def published: SocketAddress[Host] =
    SocketAddress(
      Host.fromString(getHost).getOrElse(host"localhost"),
      Port.fromInt(getMappedPort(9042)).getOrElse(port"9042")
    )

object CassandraNode:
  private def freePort(): Int = Using.resource(new java.net.ServerSocket(0))(_.getLocalPort)

/** A session over a cluster of three nodes in one data center (racks r1, r1, r2), started in turn
  * on one Docker network; the session reaches the nodes through their published ports with an
  * [[AddressTranslator]]. Every scenario runs with the negotiated protocol version and with v4; the
  * last test stops a node.
  */
abstract class ClusterScenarios(image: String, version: String) extends CatsEffectSuite:

  override val munitIOTimeout: Duration = 3.minutes

  private val network = Network.newNetwork()

  private val nodes: Vector[CassandraNode] = Vector(
    new CassandraNode(image, "node1", "r1", network),
    new CassandraNode(image, "node2", "r1", network),
    new CassandraNode(image, "node3", "r2", network)
  )

  override def beforeAll(): Unit =
    super.beforeAll()
    nodes.foreach(_.start())
    awaitRing(deadline = System.nanoTime() + 2.minutes.toNanos)

  /** A node reports "Startup complete" before the others learn through gossip that it is up, so
    * waits until every node lists every node as up and normal (`UN`).
    */
  @scala.annotation.tailrec
  private def awaitRing(deadline: Long): Unit =
    val complete = nodes.forall { node =>
      node
        .execInContainer("nodetool", "status")
        .getStdout
        .linesIterator
        .count(_.startsWith("UN")) ==
        nodes.size
    }
    if !complete then
      if System.nanoTime() > deadline then fail("the nodes did not all see each other in time")
      Thread.sleep(500)
      awaitRing(deadline)

  override def afterAll(): Unit =
    nodes.foreach(node => Try(node.stop()).fold(_ => (), identity))
    Try(network.close()).fold(_ => (), identity)
    super.afterAll()

  private final case class Mode(key: String, protocol: Option[ProtocolVersion])

  private val Modes: List[Mode] =
    List(Mode("negotiated", None), Mode("v4", Some(ProtocolVersion.V4)))

  private def translator =
    AddressTranslator.fromMap(nodes.map(n => n.advertised -> n.published).toMap)

  private def session(mode: Mode, keyspace: Option[String] = None) =
    Session.cluster[IO](
      List(nodes(0).published),
      SessionConfig[IO](
        connection = ConnectionConfig[IO](protocolVersion = mode.protocol),
        keyspace = keyspace
      ),
      ClusterConfig(addressTranslator = translator)
    )

  private def ddl(session: Session[IO], text: String): IO[Unit] =
    session.execute(Fragment.const(text).command)(Void).void

  private val hostId: Query[Void, UUID] = cql"SELECT host_id FROM system.local".query(uuid)

  private def scenario(name: String)(body: (Mode, Session[IO]) => IO[Unit])(using Location): Unit =
    Modes.foreach { mode =>
      test(s"[$version cluster ${mode.key}] $name")(session(mode).use(body(mode, _)))
    }

  scenario("the session finds every node and spreads requests over them") { (mode, session) =>
    List.fill(6)(session.unique(hostId)(Void)).sequence.map { ids =>
      // the exact rotation is in ClusterGoldenSuite; here a pool may come up between requests
      assertEquals(ids.distinct.size, 3, ids)
      assertEquals(
        session.version,
        mode.protocol.getOrElse(ProtocolVersion.V5)
      )
    }
  }

  /** `nodetool getendpoints` of `key` on node 1: the replicas as Cassandra places them. */
  private def endpoints(keyspace: String, key: Int): IO[Set[String]] =
    IO.blocking(nodes(0).execInContainer("nodetool", "getendpoints", keyspace, "t", key.toString))
      .map(_.getStdout.linesIterator.map(_.trim).filter(_.nonEmpty).toSet)

  /** The replicas routing computes for `key`, once the session has read the keyspace. */
  private def routed(session: Session[IO], keyspace: String, key: Int): IO[Set[String]] =
    val cluster = session.asInstanceOf[SessionImpl[IO]].executor.asInstanceOf[Cluster[IO]]
    val read    = cluster.replicasOf(keyspace, ByteVector.fromInt(key))
    (IO.sleep(100.millis) *> read)
      .iterateUntil(_.nonEmpty)
      .timeout(10.seconds)
      .map(
        _.map(_.rpcAddress.host.toString).toSet
      )

  scenario("routing computes the replicas Cassandra uses") { (mode, session) =>
    val strategies = List(
      s"simple_${mode.key}" -> "{'class': 'SimpleStrategy', 'replication_factor': 2}",
      s"nts_${mode.key}"    -> "{'class': 'NetworkTopologyStrategy', 'dc1': 2}"
    )
    strategies.traverse_ { (keyspace, replication) =>
      ddl(session, s"CREATE KEYSPACE $keyspace WITH replication = $replication") *>
        ddl(session, s"CREATE TABLE $keyspace.t (k int PRIMARY KEY)") *>
        (0 until 20).toList.traverse_ { key =>
          (routed(session, keyspace, key), endpoints(keyspace, key)).tupled.map { (ours, theirs) =>
            assertEquals(ours, theirs, s"$keyspace key $key")
          }
        }
    }
  }

  scenario("a new table can be used on every node right after it is created") { (mode, session) =>
    val keyspace = s"agreement_${mode.key}"
    val insert   = cql"INSERT INTO #$keyspace.t (k, v) VALUES ($int, $text)".command
    val select   = cql"SELECT v FROM #$keyspace.t WHERE k = $int".query(text)
    for
      _ <- ddl(
        session,
        s"CREATE KEYSPACE $keyspace WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}"
      )
      _      <- ddl(session, s"CREATE TABLE $keyspace.t (k int PRIMARY KEY, v text)")
      _      <- (1 to 9).toList.traverse_(k => session.execute(insert)((k, s"v$k")))
      values <- (1 to 9).toList.traverse(k => session.unique(select)(k))
    yield assertEquals(values, (1 to 9).map(k => s"v$k").toList)
  }

  scenario("USE through run switches the connections to every node") { (mode, session) =>
    val keyspace = s"run_use_${mode.key}"
    for
      _ <- ddl(
        session,
        s"CREATE KEYSPACE $keyspace WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}"
      )
      _       <- ddl(session, s"CREATE TABLE $keyspace.t (k int PRIMARY KEY)")
      used    <- session.run(s"USE $keyspace")
      ids     <- List.fill(6)(session.unique(hostId)(Void)).sequence
      results <- List.fill(9)(session.run("SELECT k FROM t")).sequence
    yield
      assert(
        used match
          case Outcome.KeyspaceSet(`keyspace`, _) => true
          case _                                  => false
        ,
        used
      )
      assertEquals(ids.distinct.size, 3, ids)
      assert(results.forall(_.isInstanceOf[Outcome.Rows]), results)
  }

  // ---- under load, while a node freezes and another crashes ----------------------------------

  private val Workers  = 64
  private val Patience = 2.seconds

  /** A request of the load; `node` is what tells the node that answered, None when nothing does. */
  private final case class Call(
      kind: String,
      end: FiniteDuration,
      took: FiniteDuration,
      node: Either[Throwable, Option[String]]
  )

  /** Every request of a load. */
  private final class Calls(all: Ref[IO, Vector[Call]]):
    def get: IO[Vector[Call]] = all.get

    /** Runs and records a request of `kind`; `node` finds in its result the node that answered. */
    def apply[A](kind: String, request: IO[A])(
        node: A => Option[String]
    ): IO[Either[Throwable, A]] =
      (request.attempt.timed, IO.monotonic).flatMapN { case ((took, result), end) =>
        all.update(_ :+ Call(kind, end, took, result.map(node))).as(result)
      }

    /** The calls that end in the `duration` from now. */
    def during(duration: FiniteDuration): IO[Vector[Call]] =
      IO.monotonic.flatMap(from => IO.sleep(duration) *> all.get.map(_.filter(_.end >= from)))

  /** Whether the server gave up a conditional write because others wrote the same row; it does so
    * without faults too. The write may have applied.
    */
  private def contended(error: Throwable): Boolean = error match
    case error: CassandraError =>
      error.kind match
        case _: ErrorKind.CasWriteUnknown    => true
        case timeout: ErrorKind.WriteTimeout => timeout.writeType == WriteType.Cas
        case _                               => false
    case _ => false

  /** What is wrong with `calls` when requests of every kind should succeed on `count` nodes. */
  private def problems(calls: Vector[Call], kinds: Set[String], count: Int): List[String] =
    kinds.toList.flatMap { kind =>
      val nodes = calls.filter(_.kind == kind).map(_.node).filterNot(_.left.exists(contended))
      val named = nodes.flatMap(_.toOption.flatten).distinct.size
      List(
        Option.when(nodes.isEmpty)(s"no $kind ended"),
        nodes.collectFirst { case Left(error) => s"a $kind failed: $error" },
        Option.when(named != 0 && named != count)(s"$named nodes answered a $kind, not $count")
      ).flatten
    }

  /** The calls of a load, and when the node crashed. */
  private final case class Faults(calls: Vector[Call], crash: FiniteDuration):
    /** The errors of the requests of `kind` that ended before the crash, and of those after it,
      * without the [[contended]] ones.
      */
    def failures(kind: String): (Vector[Throwable], Vector[Throwable]) =
      val (before, after) = calls
        .filter(_.kind == kind)
        .flatMap(call => call.node.left.toOption.filterNot(contended).map(call.end -> _))
        .partition(_._1 < crash)
      (before.map(_._2), after.map(_._2))

  /** Has [[Workers]] workers repeat `step`, without pause, while a node freezes and then another
    * crashes. Checks that the load goes on over the other two nodes, that both come back into use,
    * and that no request outlives its timeout by much. `kinds` are the kinds of requests that
    * `step` makes; those that name their node must be served by every node that is up.
    */
  private def throughFaults(name: String, kinds: Set[String])(
      step: (Calls, Int) => IO[Unit]
  ): IO[Faults] =
    for
      calls   <- Ref[IO].of(Vector.empty[Call]).map(new Calls(_))
      stopped <- Ref[IO].of(false)
      load = List.range(0, Workers).parTraverse_(id => step(calls, id).untilM_(stopped.get))
      // in the background of its use, so that the load ends with a failed check too
      result <- load.background.use { join =>
        // how long until every node answers and all calls of a second succeed
        def recovered(since: String): IO[FiniteDuration] =
          IO.monotonic.flatMap { start =>
            def check: IO[FiniteDuration] =
              (calls.during(1.second), IO.monotonic).flatMapN { (last, now) =>
                val wrong = problems(last, kinds, nodes.size)
                if wrong.isEmpty then IO.pure(now - start)
                else if now - start < 60.seconds then check
                else IO(fail(s"not back 60 s after $since: ${wrong.mkString("; ")}"))
              }
            check
          }
        for
          _      <- recovered("the start")
          _      <- IO.blocking(nodes(1).pause())
          frozen <- (IO.sleep(8.seconds) *> calls.during(2.seconds))
            .guarantee(IO.blocking(nodes(1).unpause()))
          thawed <- recovered("the freeze")
          crash  <- IO.monotonic
          // node 1 also has the control connection
          _       <- IO.blocking(nodes(0).crash())
          crashed <- (IO.sleep(3.seconds) *> calls.during(2.seconds))
            .guarantee(IO.blocking(nodes(0).restart()))
          back <- recovered("the crash")
          _    <- stopped.set(true)
          _    <- join.flatMap(_.embedNever).timeout(20.seconds)
        yield (frozen, thawed, crash, crashed, back)
      }
      (frozen, thawed, crash, crashed, back) = result
      all <- calls.get
    yield
      val faults  = Faults(all, crash)
      val slowest = all.map(_.took).max
      val failed  = kinds.toList.sorted.map { kind =>
        val (before, after) = faults.failures(kind)
        s"${before.size} + ${after.size} ${kind}s"
      }
      println(
        s"[$version cluster $name] ${all.size} calls; failed before + after the crash: " +
          s"${failed.mkString(", ")}; contended ${all.count(_.node.left.exists(contended))}; " +
          s"the slowest took ${slowest.toMillis} ms; back ${thawed.toSeconds} s after the freeze " +
          s"and ${back.toSeconds} s after the crash"
      )
      assertEquals(problems(frozen, kinds, 2), Nil, "while a node is frozen")
      assertEquals(problems(crashed, kinds, 2), Nil, "while a node is down")
      // a request goes to another node only once its connection closed, within the timeout
      assert(slowest < Patience * 3, s"a call took $slowest")
      faults

  /** Creates `table` in a new keyspace with three replicas, then runs `body` in a session that
    * notices a dead node soon.
    */
  private def loaded(mode: Mode, inFlight: Int, keyspace: String, table: String)(
      body: Session[IO] => IO[Unit]
  ): IO[Unit] =
    val config = SessionConfig[IO](
      connection = ConnectionConfig[IO](
        protocolVersion = mode.protocol,
        requestTimeout = Patience,
        maxInFlight = inFlight,
        heartbeatInterval = Some(1.second)
      )
    )
    val cluster = ClusterConfig(
      addressTranslator = translator,
      reconnection = Backoff(base = 500.millis, max = 2.seconds)
    )
    val create = session(mode).use { session =>
      ddl(
        session,
        s"CREATE KEYSPACE $keyspace WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}"
      ) *> ddl(session, s"CREATE TABLE $keyspace.$table")
    }
    create *> Session.cluster[IO](List(nodes(0).published), config, cluster).use(body)

  /** Every row of `query` as all three replicas have them: the crashed one may have lost what it
    * had not synced, the frozen one may still wait for its hints. Tried again for a while, as the
    * nodes have to see each other up.
    */
  private def everywhere[A](session: Session[IO], query: Query[Void, A]): IO[List[A]] =
    val all = query.withOptions(
      _.copy(consistency = Some(Consistency.All), timeout = Some(20.seconds))
    )
    session
      .execute(all)(Void)
      .handleErrorWith(_ => IO.sleep(1.second).as(Nil))
      .iterateUntil(_.nonEmpty)
      .timeout(60.seconds)

  private def readNode(session: Session[IO], calls: Calls): IO[Unit] =
    val query = hostId.withOptions(_.copy(idempotent = Some(true)))
    calls("read", session.unique(query)(Void))(id => Some(id.toString)).void

  Modes.foreach { mode =>
    test(s"[$version cluster ${mode.key}] no write is lost while a node freezes and one crashes") {
      val keyspace = s"load_${mode.key}"
      val write    = cql"INSERT INTO #$keyspace.t (worker, n) VALUES ($int, $int)".command
        .withOptions(_.copy(idempotent = Some(true), consistency = Some(Consistency.LocalQuorum)))
      val rows = cql"SELECT worker, n FROM #$keyspace.t".query(int *: int)
      // fewer ids than a node's share of the workers, so that requests also wait for one
      loaded(mode, 8, keyspace, "t (worker int, n int, PRIMARY KEY (worker, n))") { session =>
        for
          count        <- Ref[IO].of(0)
          acknowledged <- Ref[IO].of(Set.empty[(Int, Int)])
          faults <- throughFaults(s"${mode.key} writes", Set("read", "write")) { (calls, id) =>
            readNode(session, calls) *> count.getAndUpdate(_ + 1).flatMap { n =>
              calls("write", session.execute(write)((id, n)))(i => Some(i.coordinator.toString))
                .flatMap(result => acknowledged.update(_ + (id -> n)).whenA(result.isRight))
            }
          }
          written <- acknowledged.get
          found   <- everywhere(session, rows)
        yield
          List("read", "write").foreach { kind =>
            val (before, after) = faults.failures(kind)
            assert(before.forall(_.isInstanceOf[RequestTimeout]), before.distinct)
            assertEquals(after, Vector.empty, s"the crash fails no idempotent $kind")
          }
          assertEquals(written -- found, Set.empty, "acknowledged writes lost")
      }
    }

    test(
      s"[$version cluster ${mode.key}] a seat has one owner while a node freezes and one crashes"
    ) {
      val keyspace = s"lwt_${mode.key}"
      val claim    =
        cql"INSERT INTO #$keyspace.seats (seat, owner) VALUES ($int, $int) IF NOT EXISTS".command
          .withOptions(_.copy(timeout = Some(5.seconds)))
      val owners = cql"SELECT seat, owner FROM #$keyspace.seats".query(int *: int)
      // the workers of a group claim the same seat at once
      val groups = Workers / 4
      loaded(mode, Workers, keyspace, "seats (seat int PRIMARY KEY, owner int)") { session =>
        for
          next    <- List.range(0, groups).traverse(Ref[IO].of(_))
          answers <- Ref[IO].of(Set.empty[(Int, Int)])
          faults  <- throughFaults(s"${mode.key} lwt", Set("read", "claim")) { (calls, id) =>
            val current = next(id % groups)
            // a claim without an answer may have won: the worker claims the seat again to know
            readNode(session, calls) *> current.get.flatMap { seat =>
              calls("claim", session.executeConditional(claim, int *: int)((seat, id)))(_ => None)
                .flatMap {
                  case Right(answer) =>
                    val owner = answer match
                      case Conditional.Applied                    => id
                      case Conditional.NotApplied(Some((_, own))) => own
                      case Conditional.NotApplied(None)           => -1
                    answers.update(_ + (seat -> owner)) *>
                      current.update(now => if now == seat then seat + groups else now)
                  case Left(_) => IO.unit
                }
            }
          }
          told  <- answers.get
          found <- everywhere(session, owners)
        yield
          // only a lost connection leaves a claim without an answer: the session does not try it
          // again, as it is not idempotent
          val (before, after) = faults.failures("claim")
          assert((before ++ after).forall(_.isInstanceOf[ConnectionClosed]), before ++ after)
          assertEquals(faults.failures("read")._2, Vector.empty, "the crash fails no read")
          val disputed = told.groupMap(_._1)(_._2).filter(_._2.size > 1)
          assertEquals(disputed, Map.empty[Int, Set[Int]], "seats with two owners")
          assertEquals(told -- found, Set.empty, "owners that the table does not have")
      }
    }
  }

  test(s"[$version cluster] a stopped node is left out of query plans") {
    session(Modes.head).use { session =>
      for
        before <- List.fill(3)(session.unique(hostId)(Void)).sequence
        _      <- IO.blocking(
          nodes(2).getDockerClient.stopContainerCmd(nodes(2).getContainerId).exec()
        )
        _     <- IO.sleep(3.seconds)
        after <- List.fill(6)(session.unique(hostId)(Void)).sequence
      yield
        assertEquals(before.distinct.size, 3)
        assertEquals(after.distinct.size, 2)
        assert(after.toSet.subsetOf(before.toSet))
    }
  }

class Cassandra50Cluster extends ClusterScenarios("cassandra:5.0", "5.0")
