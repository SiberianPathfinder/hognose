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

import cats.effect.{Deferred, Ref, Resource, Temporal}
import cats.effect.std.Supervisor
import cats.effect.implicits.parallelForGenSpawn
import cats.effect.syntax.all.*
import cats.syntax.all.*
import com.comcast.ip4s.{Host, IpAddress, SocketAddress}
import fs2.Stream
import fs2.concurrent.Topic
import fs2.io.net.Network
import scodec.Err
import scodec.bits.ByteVector
import hognose.core.{
  CassandraError,
  Connection,
  ConnectionConfig,
  ConnectionException,
  UnsupportedProtocolVersion
}
import hognose.core.net.RequestOptions
import hognose.cql.{eventTypeOf, unpreparedId, Exchange, Executed, Executor}
import hognose.cql.cluster.SystemTables.PeersTable
import hognose.protocol.{ProtocolException, ProtocolVersion}
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.frame.FrameBody
import hognose.protocol.message.{
  EventBody,
  EventType,
  Request,
  Response,
  ResultBody,
  SchemaTarget,
  StatusChangeType
}

import java.util.UUID
import scala.concurrent.duration.*

/** A node the cluster knows: what the system tables say about it, where to connect, and its pool
  * when it serves requests (it is in the local data center, or remote nodes are used).
  */
private[cluster] final case class Member[F[_]](
    info: NodeInfo,
    endpoint: SocketAddress[Host],
    pool: Option[NodePool[F]],
    release: F[Unit]
)

/** What the cluster looks like, as last read from the system tables.
  *
  * @param order
  *   the host ids in a stable order, the order of query plans before rotation.
  * @param murmur3
  *   whether the partitioner is `Murmur3Partitioner`, so that replicas can be computed.
  */
private[cluster] final case class Topology[F[_]](
    localDc: String,
    members: Map[UUID, Member[F]],
    order: Vector[UUID],
    ring: TokenRing[UUID],
    keyspaces: Map[String, Replication],
    murmur3: Boolean
)

/** What requests need of the cluster, computed once until the topology or a pool changes.
  *
  * @param up
  *   the members whose pool has an open connection, in the stable order.
  * @param plan
  *   the query plan of a request from its replicas and the counter, see [[LoadBalancing.plan]].
  */
private final case class View[F[_]](
    topology: Topology[F],
    up: List[Member[F]],
    plan: (List[UUID], Long) => List[UUID]
)

/** The current [[View]], `None` when it must be computed again. `version` counts the changes, so
  * that a view computed while something changed is not kept.
  */
private final case class Views[F[_]](version: Long, current: Option[View[F]])

/** The answer to a request: the member and connection that gave it, the response frame, and how
  * many executions were started for it.
  */
private final case class Answer[F[_]](
    member: Member[F],
    connection: Connection[F],
    frame: FrameBody[Response],
    executions: Int = 1
):
  def response: Response = frame.message

/** The control connection: an open connection to one node with every event type registered. */
private final case class Control[F[_]](
    connection: Connection[F],
    endpoint: SocketAddress[Host],
    events: Stream[F, EventBody]
)

/** The executor of a session over a cluster.
  *
  * '''Discovery.''' The control connection is opened to the first contact point that answers,
  * registers every event type, and reads `system.local`, the peers table and
  * `system_schema.keyspaces`. Every node found gets a [[NodePool]] when it serves requests; its
  * endpoint is the contact point for the control connection's node and the translated advertised
  * address for the others. Topology and status events keep the view current: `TOPOLOGY_CHANGE`
  * reads the nodes again, `STATUS_CHANGE UP` reconnects that node's pool now, keyspace schema
  * changes read the keyspaces again. Every event is also published to [[events]]. When the control
  * connection closes, another is opened, to a node that is up or else a contact point, with the
  * reconnection backoff, and everything is read again.
  *
  * '''Requests.''' See [[Executor.run]], [[ClusterConfig]] and [[LoadBalancing.plan]]; plans
  * contain only nodes whose pool has an open connection.
  */
private[cql] final class Cluster[F[_]] private (
    val version: ProtocolVersion,
    contactPoints: List[SocketAddress[Host]],
    connectionConfig: ConnectionConfig[F],
    config: ClusterConfig,
    keyspace: Ref[F, Option[String]],
    state: Ref[F, Option[Topology[F]]],
    views: Ref[F, Views[F]],
    control: Ref[F, Option[Control[F]]],
    peersTable: Ref[F, Option[PeersTable]],
    down: Ref[F, Set[SocketAddress[IpAddress]]],
    counter: Ref[F, Long],
    topic: Topic[F, EventBody],
    onUp: Connection[F] => F[Unit]
)(using F: Temporal[F], network: Network[F])
    extends Executor[F]:

  /** Every connection after the first control connection uses the version it agreed on. */
  private val pinned: ConnectionConfig[F] = connectionConfig.copy(protocolVersion = Some(version))

  /** Runs the exchange; when it changed the schema, returns once the nodes agree on it (see
    * [[awaitAgreement]]).
    */
  def run(exchange: Exchange[F]): F[Executed] =
    execute(exchange).flatMap { answer =>
      val executed = Executed
        .of(answer.connection, answer.frame)
        .copy(node = Some(answer.member.info), speculativeExecutions = answer.executions - 1)
      answer.response match
        case Response.Result(ResultBody.SchemaChanged(_)) =>
          awaitAgreement(answer.connection).as(executed)
        case _ => F.pure(executed)
    }

  def prepare(sql: String): F[Response] =
    val exchange =
      Exchange[F](sql, F.pure(Request.Prepare(sql)), RequestOptions.default, true, None, None)
    execute(exchange).flatMap { answer =>
      if !config.prepareOnAllNodes then F.pure(answer.response)
      else
        upMembers.flatMap { members =>
          members
            .filterNot(_.info.hostId == answer.member.info.hostId)
            .parTraverse_(other =>
              other.pool.flatTraverse(_.connection).flatMap(_.traverse_(prepareOn(_, sql)))
            )
            // in the background: a node that hangs must not hold back the statement, and one that is
            // asked to execute it first reports it unknown
            .start
            .as(answer.response)
        }
    }

  def events(types: Set[EventType]): Stream[F, EventBody] =
    topic.subscribe(1024).filter(event => types.contains(eventTypeOf(event)))

  def keyspaceChanged(name: String): F[Unit] = keyspace.set(Some(name))

  def pools: F[List[(String, List[Connection[F]])]] =
    state.get.flatMap {
      case None           => F.pure(Nil)
      case Some(topology) =>
        topology.order.toList.flatMap(topology.members.get).flatTraverse { member =>
          member.pool.toList.traverse(_.connections.map(member.endpoint.toString -> _))
        }
    }

  /** Waits, for at most `schemaAgreementTimeout`, until the control connection's node and every
    * peer that is up (see [[agreed]]) report the schema version of `coordinator`, the node that ran
    * the change, read first. Comparing the versions only with each other is not enough: right after
    * the change, the other nodes may not have it yet and the peers table may still list the
    * coordinator's old version, so that all versions agree on the old schema. When the
    * coordinator's version cannot be read, any single version will do.
    */
  private def awaitAgreement(coordinator: Connection[F]): F[Unit] =
    if config.schemaAgreementTimeout <= Duration.Zero then F.unit
    else
      SystemTables
        .local(coordinator)
        .attempt
        .flatMap { local =>
          val target        = local.toOption.flatMap(_.node.schemaVersion)
          def loop: F[Unit] =
            agreed(target)
              .handleError(_ => false)
              .ifM(F.unit, F.sleep(config.schemaAgreementInterval) *> loop)
          loop
        }
        .timeoutTo(config.schemaAgreementTimeout, F.unit)

  /** The replicas of the partition `key` of `keyspace`, as routing computes them: empty when the
    * keyspace or its strategy is unknown. For tests.
    */
  private[cql] def replicasOf(keyspace: String, key: ByteVector): F[List[NodeInfo]] =
    state.get.map(_.toList.flatMap { topology =>
      topology.keyspaces.get(keyspace).toList.flatMap { replication =>
        topology.ring
          .replicas(replication, Token.of(key))
          .flatMap(topology.members.get)
          .map(_.info)
      }
    })

  /** Whether the control connection's node and every peer that is up report `target`, or one
    * version when it is `None`. A node without a pool (in a remote data center) counts as up unless
    * the last status event said it is down.
    */
  private def agreed(target: Option[UUID]): F[Boolean] =
    control.get.flatMap {
      case None          => F.pure(false)
      case Some(current) =>
        for
          local   <- SystemTables.local(current.connection)
          table   <- peersTable.get
          peers   <- SystemTables.peers(current.connection, table)
          known   <- state.get.map(_.toList.flatMap(_.members.values))
          dead    <- down.get
          members <- known.filterA(m => m.pool.fold(F.pure(!dead(m.info.rpcAddress)))(_.isUp))
        yield
          val up       = members.map(_.info.hostId).toSet
          val versions = (local.node :: peers._2.filter(peer => up.contains(peer.hostId)))
            .map(_.schemaVersion)
          versions.forall(_.isDefined) && versions.distinct.size == 1 &&
          target.forall(version => versions.headOption.flatten.contains(version))
    }

  /** PREPARE of `sql` on one connection, its failure ignored: the node prepares the statement again
    * when it reports it unknown.
    */
  private def prepareOn(connection: Connection[F], sql: String): F[Unit] =
    connection.ask(Request.Prepare(sql)).attempt.void

  /** The members whose pool has an open connection, in the stable order. */
  private def upMembers: F[List[Member[F]]] = view.map(_.toList.flatMap(_.up))

  /** The current view; `None` before the first read of the cluster and after its release. */
  private def view: F[Option[View[F]]] =
    views.get.flatMap {
      case Views(version, None) => state.get.flatMap(viewOf(version, _))
      case Views(_, view)       => F.pure(view)
    }

  /** The view of `topology`, kept unless something changed since `version`. */
  private def viewOf(version: Long, topology: Option[Topology[F]]): F[Option[View[F]]] =
    topology
      .traverse { topology =>
        topology.order.toList
          .flatMap(topology.members.get)
          .filterA(_.pool.fold(F.pure(false))(_.isUp))
          .map { up =>
            val datacenter = (id: UUID) => topology.members.get(id).fold("")(_.info.datacenter)
            val plan = LoadBalancing.planner(config.loadBalancing, topology.localDc, datacenter)(
              up.map(_.info.hostId).toVector
            )
            View(topology, up, plan)
          }
      }
      .flatTap(view =>
        views.update(vs => if vs.version == version then Views(version, view) else vs)
      )

  /** Has the view computed again; to run after every change of what it is computed from. */
  private def outdated: F[Unit] = views.update(vs => Views(vs.version + 1, None))

  private def setTopology(f: Option[Topology[F]] => Option[Topology[F]]): F[Unit] =
    F.uncancelable(_ => state.update(f) *> outdated)

  /** The query plan of `exchange`: see [[LoadBalancing.plan]]. */
  private def planOf(exchange: Exchange[F]): F[List[Member[F]]] =
    (view, counter.getAndUpdate(_ + 1)).mapN {
      case (None, _)       => Nil
      case (Some(view), n) =>
        val topology = view.topology
        val replicas = exchange.routing.filter(_ => topology.murmur3).toList.flatMap { routing =>
          topology.keyspaces.get(routing.keyspace).toList.flatMap { replication =>
            topology.ring.replicas(replication, Token.of(routing.key))
          }
        }
        view.plan(replicas, n).flatMap(topology.members.get)
    }

  /** Runs `exchange` along its plan, speculatively when configured and idempotent; returns the
    * member that answered with the response.
    */
  private def execute(exchange: Exchange[F]): F[Answer[F]] =
    planOf(exchange).flatMap { plan =>
      config.speculativeExecution match
        case SpeculativeExecution.Constant(delay, executions)
            if exchange.idempotent && executions > 1 =>
          speculate(exchange, plan, delay, executions)
        case _ => alone(exchange, plan, Vector.empty, 0)
    }

  /** The only execution of a request: tries the nodes of `plan` until one answers. `errors` are
    * those of the nodes before.
    */
  private def alone(
      exchange: Exchange[F],
      plan: List[Member[F]],
      errors: Vector[(SocketAddress[Host], Throwable)],
      retries: Int
  ): F[Answer[F]] =
    plan match
      case Nil            => F.raiseError(NoNodeAvailable(exchange.statement, errors.toList))
      case member :: rest =>
        ask(exchange, member, retries)((error, retries) =>
          alone(exchange, rest, errors ++ error, retries)
        )

  /** One of several executions of a request: like [[alone]], with the nodes `remaining` and the
    * `errors` shared between them.
    */
  private def shared(
      exchange: Exchange[F],
      remaining: Ref[F, List[Member[F]]],
      errors: Ref[F, Vector[(SocketAddress[Host], Throwable)]],
      retries: Int
  ): F[Answer[F]] =
    remaining
      .modify {
        case head :: tail => (tail, Some(head))
        case Nil          => (Nil, None)
      }
      .flatMap {
        case None =>
          errors.get.flatMap(es => F.raiseError(NoNodeAvailable(exchange.statement, es.toList)))
        case Some(member) =>
          ask(exchange, member, retries)((error, retries) =>
            errors.update(_ ++ error) *> shared(exchange, remaining, errors, retries)
          )
      }

  /** Asks `member`, again as the retry policy decides. `next` goes on with the next node, given the
    * error of this one (`None` when it had no open connection) and the retries so far. A node that
    * answers Unprepared gets the statement prepared again and the request once more; a failure to
    * prepare it goes to the retry policy too.
    */
  private def ask(exchange: Exchange[F], member: Member[F], retries: Int)(
      next: (Option[(SocketAddress[Host], Throwable)], Int) => F[Answer[F]]
  ): F[Answer[F]] =
    def attempt(connection: Connection[F], retries: Int, reprepared: Boolean): F[Answer[F]] =
      def decide(error: Throwable, idempotent: Boolean): F[Answer[F]] =
        config.retryPolicy.decide(error, idempotent, retries) match
          case RetryDecision.RetrySame => attempt(connection, retries + 1, reprepared)
          case RetryDecision.RetryNext => next(Some(member.endpoint -> error), retries + 1)
          case RetryDecision.Rethrow   => F.raiseError(error)
      exchange.build
        .flatMap(connection.askFrame(_, exchange.options))
        .map(frame => Answer(member, connection, frame))
        .handleErrorWith { error =>
          (error, exchange.reprepare) match
            case (e: CassandraError, Some(again)) if !reprepared && unpreparedId(e).isDefined =>
              unpreparedId(e).traverse_(again(connection, _)).attempt.flatMap {
                case Right(_) => attempt(connection, retries, reprepared = true)
                // the node did not run the statement, so another may, idempotent or not
                case Left(failure @ (_: CassandraError | _: ConnectionException)) =>
                  decide(failure, idempotent = true)
                case Left(failure) => F.raiseError(failure)
              }
            case _ => decide(error, exchange.idempotent)
        }

    member.pool.flatTraverse(_.connection).flatMap {
      case None             => next(None, retries)
      case Some(connection) => attempt(connection, retries, reprepared = false)
    }

  /** Starts an execution now and one more after each `delay` without an answer, up to `executions`;
    * the first answer wins, the others are cancelled. Fails with the error of the last execution
    * when every running one failed: an execution fails only when the retry policy rethrows or the
    * plan has no node left, and neither is helped by starting another.
    */
  private def speculate(
      exchange: Exchange[F],
      plan: List[Member[F]],
      delay: FiniteDuration,
      executions: Int
  ): F[Answer[F]] =
    Supervisor[F](await = false).use { supervisor =>
      for
        remaining <- Ref[F].of(plan)
        errors    <- Ref[F].of(Vector.empty[(SocketAddress[Host], Throwable)])
        winner    <- Deferred[F, Either[Throwable, Answer[F]]]
        running   <- Ref[F].of(0)
        started   <- Ref[F].of(0)
        exhausted = (started.get, remaining.get).mapN((n, left) => n >= executions || left.isEmpty)
        finish    = (outcome: Either[Throwable, Answer[F]]) =>
          outcome match
            case Right(answer) => winner.complete(Right(answer)).void
            case Left(error)   =>
              running.updateAndGet(_ - 1).flatMap { left =>
                winner.complete(Left(error)).void.whenA(left == 0)
              }
        launch = running.update(_ + 1) *> started.update(_ + 1) *>
          supervisor.supervise(shared(exchange, remaining, errors, 0).attempt.flatMap(finish)).void
        _ <- launch
        _ <- supervisor.supervise(
          (F.sleep(delay) *> (winner.tryGet, exhausted).tupled)
            .flatMap {
              case (None, false) => launch.as(true)
              case _             => F.pure(false)
            }
            .iterateWhile(identity)
        )
        answer <- winner.get.rethrow
        count  <- started.get
      yield answer.copy(executions = count)
    }

  // Discovery

  /** A control connection to `endpoint` with the cluster read through it. Which peers table there
    * is depends on the node, so it is found out again.
    */
  private def openAndRefresh(endpoint: SocketAddress[Host]): Resource[F, Control[F]] =
    Cluster.openControl(endpoint, pinned).evalTap(peersTable.set(None) *> refresh(_))

  /** Serves `current` until it closes. */
  private def serve(current: Control[F]): F[Unit] =
    val handling =
      current.events.evalMap(handle(current, _)).compile.drain
    (control.set(Some(current)) *> F.race(handling, current.connection.closed).void)
      .guarantee(control.set(None))

  /** Looks for a new control connection (the nodes that are up, then the contact points) and serves
    * it, forever. A connection is closed when it closes on its own, fails to read the cluster, or
    * the cluster is released meanwhile.
    */
  private def reconnect(failures: Int): F[Unit] =
    upMembers.flatMap { members =>
      val candidates = (members.map(_.endpoint) ++ contactPoints).distinct
      Cluster
        .firstOf(candidates)(openAndRefresh)
        .use {
          case Right(current) => serve(current).as(1)
          case Left(_)        => F.sleep(config.reconnection.delay(failures)).as(failures + 1)
        }
        .flatMap(reconnect)
    }

  /** Publishes `event` and keeps the view current, trying again with the reconnection backoff when
    * reading the cluster fails: no other event may come to repair the view. [[serve]] ends it when
    * the connection closes.
    */
  private def handle(current: Control[F], event: EventBody): F[Unit] =
    def attempt(failures: Int): F[Unit] =
      follow(current, event).handleErrorWith { _ =>
        F.sleep(config.reconnection.delay(failures)) *> attempt(failures + 1)
      }
    topic.publish1(event) *> attempt(1)

  /** Brings the view up to date with `event`. */
  private def follow(current: Control[F], event: EventBody): F[Unit] =
    event match
      case EventBody.TopologyChange(_, _)                       => refreshNodes(current)
      case EventBody.StatusChange(StatusChangeType.Up, address) =>
        down.update(_ - address) *> state.get.flatMap {
          case Some(topology) =>
            topology.members.values.find(_.info.rpcAddress == address) match
              case Some(member) => member.pool.traverse_(_.reconnectNow)
              case None         => refreshNodes(current)
          case None => F.unit
        }
      case EventBody.StatusChange(StatusChangeType.Down, address) => down.update(_ + address)
      case EventBody.SchemaChanged(change)                        =>
        change.target match
          case SchemaTarget.Keyspace(_) => refreshKeyspaces(current)
          case _                        => F.unit

  /** Reads the nodes and the keyspaces. */
  private def refresh(current: Control[F]): F[Unit] =
    refreshNodes(current) *> refreshKeyspaces(current)

  private def refreshKeyspaces(current: Control[F]): F[Unit] =
    SystemTables.keyspaces(current.connection).flatMap { keyspaces =>
      setTopology(_.map(_.copy(keyspaces = keyspaces)))
    }

  /** Reads `system.local` and the peers, then opens pools for new nodes that serve requests and
    * closes those of nodes that are gone; a node whose address changed counts as both.
    */
  private def refreshNodes(current: Control[F]): F[Unit] =
    for
      local <- SystemTables.local(current.connection)
      table <- peersTable.get
      peers <- SystemTables.peers(current.connection, table)
      _     <- peersTable.set(Some(peers._1))
      _     <- F.uncancelable(_ => update(current, local, peers._2))
    yield ()

  private def update(
      current: Control[F],
      local: SystemTables.Local,
      peers: List[NodeInfo]
  ): F[Unit] =
    state.get.flatMap { previous =>
      val localDc = previous
        .map(_.localDc)
        .orElse(config.loadBalancing.localDatacenter)
        .getOrElse(local.node.datacenter)
      val infos = (local.node :: peers.filterNot(_.hostId == local.node.hostId))
        .distinctBy(_.hostId)
      val known = previous.fold(Map.empty[UUID, Member[F]])(_.members)
      // A node at a new address (a restarted pod keeps its host id) is a new member, whose pool
      // connects there; the old one is released below.
      val kept =
        (info: NodeInfo) => known.get(info.hostId).filter(_.info.rpcAddress == info.rpcAddress)
      val serves = (info: NodeInfo) =>
        info.datacenter == localDc || config.loadBalancing.remoteNodesPerDatacenter > 0
      for
        members <- infos.traverse { info =>
          kept(info) match
            case Some(member) => F.pure(member.copy(info = info))
            case None         =>
              val endpoint =
                if info.hostId == local.node.hostId then current.endpoint
                else config.addressTranslator.translate(info.rpcAddress)
              if serves(info) then
                poolOf(endpoint).allocated.map((pool, release) =>
                  Member(info, endpoint, Some(pool), release)
                )
              else F.pure(Member[F](info, endpoint, None, F.unit))
        }
        keptIds = infos.flatMap(kept).map(_.info.hostId).toSet
        _ <- known.values
          .filterNot(member => keptIds.contains(member.info.hostId))
          .toList
          .parTraverse_(_.release)
        byId = members.map(member => member.info.hostId -> member).toMap
        ring = TokenRing(members.map(member => member.info.hostId -> member.info.tokens))(
          id => byId.get(id).fold("")(_.info.datacenter),
          id => byId.get(id).fold("")(_.info.rack)
        )
        _ <- setTopology(_ =>
          Some(
            Topology(
              localDc,
              byId,
              members.map(_.info.hostId).sortBy(_.toString).toVector,
              ring,
              previous.fold(Map.empty[String, Replication])(_.keyspaces),
              local.partitioner.exists(_.endsWith("Murmur3Partitioner"))
            )
          )
        )
      yield ()
    }

  /** The pool of a node: connections that follow the session's keyspace. */
  private def poolOf(endpoint: SocketAddress[Host]): Resource[F, NodePool[F]] =
    NodePool[F](
      endpoint,
      config.connectionsPerNode,
      config.reconnection,
      Connection.open[F](endpoint, pinned).evalMap(KeyspacedConnection(_, keyspace)),
      connection => if config.prepareOnAllNodes then onUp(connection) else F.unit,
      outdated
    )

  /** Waits until every pool has made its first attempt. */
  private def poolsReady: F[Unit] =
    state.get.flatMap(_.toList.flatMap(_.members.values.flatMap(_.pool)).parTraverse_(_.ready))

  /** Closes every pool. */
  private def releaseAll: F[Unit] =
    (state.getAndSet(None) <* outdated)
      .flatMap(_.toList.flatMap(_.members.values).parTraverse_(_.release))

private[cql] object Cluster:

  private val allEvents =
    List(EventType.TopologyChange, EventType.StatusChange, EventType.SchemaChange)

  /** Opens a control connection to `endpoint`: connected, subscribed to events, registered. */
  private def openControl[F[_]: Temporal: Network](
      endpoint: SocketAddress[Host],
      connectionConfig: ConnectionConfig[F]
  ): Resource[F, Control[F]] =
    for
      connection <- Connection.open[F](endpoint, connectionConfig)
      events     <- connection.eventSubscription
      _          <- Resource.eval(connection.ask(Request.Register(allEvents)).flatMap {
        case Response.Ready => Temporal[F].unit
        case other          =>
          Temporal[F].raiseError[Unit](
            ProtocolException(Err(s"expected READY, got ${other.opcode}"))
          )
      })
    yield Control(connection, endpoint, events)

  /** [[openControl]] in a version every node speaks: when v5 was negotiated, not configured, and
    * the cluster has nodes older than Cassandra 4.0, which only speak v4 (a rolling upgrade), the
    * connection is opened again in v4.
    */
  private def openCommon[F[_]: Temporal: Network](
      endpoint: SocketAddress[Host],
      connectionConfig: ConnectionConfig[F]
  ): Resource[F, Control[F]] =
    openControl(endpoint, connectionConfig)
      .evalTap { current =>
        val connection = current.connection
        SystemTables
          .peers(connection, None)
          .flatMap { (_, peers) =>
            peers.flatMap(_.releaseVersion).find(olderThan4).traverse_ { release =>
              val reason = s"a node of the cluster runs Cassandra $release"
              Temporal[F].raiseError[Unit](
                UnsupportedProtocolVersion(connection.remote, V5, reason)
              )
            }
          }
          .whenA(connectionConfig.protocolVersion.isEmpty && connection.version == V5)
      }
      .handleErrorWith {
        case UnsupportedProtocolVersion(_, V5, _) if connectionConfig.protocolVersion.isEmpty =>
          openControl(endpoint, connectionConfig.copy(protocolVersion = Some(V4)))
        case other => Resource.eval(Temporal[F].raiseError[Control[F]](other))
      }

  /** Whether `release` (e.g. `3.11.17`) is before Cassandra 4.0. */
  private def olderThan4(release: String): Boolean =
    release.takeWhile(_.isDigit).toIntOption.exists(_ < 4)

  /** The result of `open` for the first of `endpoints` where it succeeds, or every failure. */
  private def firstOf[F[_]: Temporal, A](endpoints: List[SocketAddress[Host]])(
      open: SocketAddress[Host] => Resource[F, A]
  ): Resource[F, Either[List[(SocketAddress[Host], Throwable)], A]] =
    endpoints.foldLeftM(Left(Nil): Either[List[(SocketAddress[Host], Throwable)], A]) {
      case (found @ Right(_), _)      => Resource.pure(found)
      case (Left(failures), endpoint) =>
        open(endpoint).attempt.map {
          case Right(a)    => Right(a)
          case Left(error) => Left(failures :+ (endpoint -> error))
        }
    }

  /** Connects to the cluster through `contactPoints` (failing with [[NoNodeAvailable]] when no
    * control connection opens), reads it, opens the pools of the nodes found, waits for their first
    * attempt, and serves the control connection in the background until released. The protocol
    * version the first control connection agrees on is used by every later connection; see
    * [[openCommon]].
    *
    * @param onUp
    *   runs on the first connection of a node that comes (back) up; the session prepares its cached
    *   statements there.
    */
  private[cql] def apply[F[_]: Temporal: Network](
      contactPoints: List[SocketAddress[Host]],
      connectionConfig: ConnectionConfig[F],
      config: ClusterConfig,
      onUp: Connection[F] => F[Unit]
  ): Resource[F, Cluster[F]] =
    for
      // held until the cluster is released, even after it closes and another replaces it
      first <- firstOf(contactPoints)(openCommon(_, connectionConfig)).evalMap {
        case Right(current) => Temporal[F].pure(current)
        case Left(errors)   =>
          Temporal[F].raiseError[Control[F]](NoNodeAvailable("the control connection", errors))
      }
      keyspace   <- Resource.eval(Ref[F].of(Option.empty[String]))
      state      <- Resource.eval(Ref[F].of(Option.empty[Topology[F]]))
      views      <- Resource.eval(Ref[F].of(Views[F](0L, None)))
      control    <- Resource.eval(Ref[F].of(Option.empty[Control[F]]))
      peersTable <- Resource.eval(Ref[F].of(Option.empty[PeersTable]))
      down       <- Resource.eval(Ref[F].of(Set.empty[SocketAddress[IpAddress]]))
      counter    <- Resource.eval(Ref[F].of(0L))
      topic      <- Resource.eval(Topic[F, EventBody])
      cluster = new Cluster[F](
        first.connection.version,
        contactPoints,
        connectionConfig,
        config,
        keyspace,
        state,
        views,
        control,
        peersTable,
        down,
        counter,
        topic,
        onUp
      )
      _ <- Resource.onFinalize(cluster.releaseAll)
      _ <- Resource.eval(cluster.refresh(first))
      _ <- (cluster.serve(first) *> cluster.reconnect(1)).background
      _ <- Resource.eval(cluster.poolsReady)
    yield cluster
