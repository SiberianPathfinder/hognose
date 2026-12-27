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

package hognose.core.net

import cats.effect.{Deferred, Poll, Ref, Resource, Temporal}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import com.comcast.ip4s.{IpAddress, SocketAddress}
import fs2.{Chunk, Stream}
import fs2.concurrent.Topic
import scodec.bits.ByteVector
import hognose.core.{ConnectionClosed, RequestTimeout, TooManyOrphans, WireEvent, WireTap, WireText}
import hognose.protocol.{ProtocolException, ProtocolVersion}
import hognose.protocol.frame.{Envelope, FrameBody}
import hognose.protocol.message.{EventBody, Messages, Request, Response}

import scala.collection.immutable.Queue
import scala.concurrent.duration.*

/** Per-request frame options.
  *
  * @param timeout
  *   how long to wait for the response, a wait for a free stream id included; `None` takes the
  *   connection's.
  */
final case class RequestOptions(
    tracing: Boolean = false,
    customPayload: Map[String, Option[ByteVector]] = Map.empty,
    timeout: Option[FiniteDuration] = None
)

object RequestOptions:
  val default: RequestOptions = RequestOptions()

/** Runs many requests at once over one [[FrameTransport]] (native_protocol spec §2.3).
  *
  * Every request takes a free stream id; the response with that id completes it. When a request
  * times out or is cancelled, its id becomes an orphan: it is not reused until the late response
  * arrives, because reusing it earlier would hand that response to the wrong request. When more
  * than `maxOrphans` ids are orphaned at once the server has stopped answering, and the connection
  * closes with [[TooManyOrphans]].
  *
  * Responses on stream -1 are server events, published to [[events]]. Any failure of the read or
  * write side closes the connection: every waiting request fails with [[ConnectionClosed]] carrying
  * the cause, and so does every later request.
  */
private[hognose] final class Multiplexer[F[_]: Temporal] private (
    val remote: SocketAddress[IpAddress],
    transport: FrameTransport[F],
    state: Ref[F, Multiplexer.State[F]],
    outbox: Ref[F, Multiplexer.Outbox[F]],
    topic: Topic[F, EventBody],
    lastRead: Ref[F, FiniteDuration],
    closedSignal: Deferred[F, Option[Throwable]],
    defaultTimeout: FiniteDuration,
    maxOrphans: Int,
    tap: WireTap[F]
):
  import Multiplexer.{
    Handoff,
    HeartbeatId,
    Never,
    Orphaned,
    Outbox,
    Reply,
    State,
    Timer,
    Waiter,
    Waiting
  }

  /** Sends `request` in a `version` envelope and waits for its response frame. Server ERROR
    * responses are returned as values; connection failures and timeouts are raised.
    */
  def exchange(
      request: Request,
      version: ProtocolVersion,
      options: RequestOptions = RequestOptions.default
  ): F[FrameBody[Response]] = roundTrip(request, version, options, ping = false)

  /** OPTIONS with `timeout`, as a heartbeat: the listener gets one [[WireEvent.Heartbeat]] with the
    * time it took instead of the request and its SUPPORTED response, which say nothing new every
    * time. A failure is raised as by [[exchange]] (and its timeout reported as one). It has a
    * stream id of its own: it asks whether the server answers, also when slow requests hold all the
    * others.
    */
  private[core] def heartbeat(version: ProtocolVersion, timeout: FiniteDuration): F[Unit] =
    val ping =
      roundTrip(Request.Options, version, RequestOptions(timeout = Some(timeout)), ping = true)
    if !tap.enabled then ping.void
    else
      Temporal[F].monotonic.flatMap { start =>
        ping >> Temporal[F].monotonic.flatMap { now =>
          tap.emit(WireEvent.Heartbeat(tap.connection, now - start))
        }
      }

  /** [[exchange]], or [[heartbeat]] when `ping`: not reported to the listener, and on its own id.
    */
  private def roundTrip(
      request: Request,
      version: ProtocolVersion,
      options: RequestOptions,
      ping: Boolean
  ): F[FrameBody[Response]] =
    val timeout = options.timeout.getOrElse(defaultTimeout)
    Deferred[F, Either[Throwable, Envelope]].flatMap { reply =>
      // The stream id is only in the header, so the request is encoded before it takes one.
      Messages
        .requestEnvelope(version, 0, request, options.tracing, options.customPayload)
        .fold(
          err => Temporal[F].raiseError(ProtocolException(err)),
          // refused here, it fails alone; the write loop would close the connection
          unnumbered =>
            if unnumbered.body.size > transport.maxBodySize then
              Temporal[F].raiseError(
                ProtocolException(Envelope.tooLarge(unnumbered.body.size, transport.maxBodySize))
              )
            else
              Temporal[F].uncancelable { poll =>
                acquire(reply, timeout, ping, poll).flatMap { id =>
                  val envelope = unnumbered.copy(stream = id)
                  // The send is not cancelable, so a registered id is always sent and its response
                  // always comes back to free it.
                  (if ping then Temporal[F].pure(None) else sent(request, envelope)).flatMap {
                    started =>
                      send(envelope) >>
                        poll(reply.get).onCancel(orphan(id, reply)).flatMap {
                          case Right(response)               => received(response, started)
                          case Left(failure: RequestTimeout) =>
                            tap.emit(WireEvent.TimedOut(tap.connection, id, timeout)) >>
                              Temporal[F].raiseError(failure)
                          case Left(failure) => Temporal[F].raiseError(failure)
                        }
                  }
                }
              }
        )
    }

  /** Server events (stream -1) from the moment of subscription. The server only sends events after
    * a REGISTER on this connection. Each subscriber buffers up to 1024 events; a subscriber that
    * falls further behind holds back the reader, and with it every response.
    */
  def events: Stream[F, EventBody] = topic.subscribe(1024)

  /** Like [[events]], but subscribed by the time the resource is acquired, so that no event sent
    * after acquisition (e.g. in answer to a REGISTER sent next) can be missed.
    */
  def eventSubscription: Resource[F, Stream[F, EventBody]] = topic.subscribeAwait(1024)

  /** Completes when the connection closes, with the cause (`None` for a deliberate close). */
  def closed: F[Option[Throwable]] = closedSignal.get

  /** Requests sent and waiting for their response (orphans not counted). */
  def inFlight: F[Int] =
    state.get.map {
      case open: State.Open[F] =>
        open.slots.values.count {
          case _: Waiting[F] => true
          case _             => false
        }
      case State.Closed(_) => 0
    }

  /** When the last frame was read, on the `Temporal` monotonic clock. */
  def lastReadAt: F[FiniteDuration] = lastRead.get

  /** Closes the connection with `cause`; waiting and later requests fail with [[ConnectionClosed]].
    * Idempotent: only the first cause is kept. Not cancelable between closing and telling the
    * waiting requests, which nothing else would wake.
    */
  def close(cause: Option[Throwable]): F[Unit] =
    state
      .flatModify {
        case open: State.Open[F] =>
          val waiting = open.slots.values.collect { case waiting: Waiting[F] =>
            waiting.reply
          }.toList
          val handoffs = open.waiters.toList.map(_.handoff)
          val lost     = ConnectionClosed(remote, cause)
          val unsent   = ConnectionClosed(remote, cause, sent = false)
          val tell     = tap.emit(WireEvent.Closed(tap.connection, cause)) >>
            waiting.traverse_(_.complete(Left(lost)).void) >>
            handoffs.traverse_(_.complete(Left(unsent)).void) >>
            closedSignal.complete(cause).void
          (State.Closed(cause), tell)
        case closed => (closed, Temporal[F].unit)
      }

  // ---- internals ----------------------------------------------------------------------------

  /** Reports `envelope` as sent; with a listener, returns when it left, for the response's time. */
  private def sent(request: Request, envelope: Envelope): F[Option[FiniteDuration]] =
    if !tap.enabled then Temporal[F].pure(None)
    else
      tap.emit(
        WireEvent.Sent(
          tap.connection,
          envelope.stream,
          envelope.opcode,
          envelope.body.size,
          WireText.request(request, tap.values)
        )
      ) >> Temporal[F].monotonic.map(Some(_))

  /** Decodes the response `envelope` and reports it, `started` being when its request left. */
  private def received(
      envelope: Envelope,
      started: Option[FiniteDuration]
  ): F[FrameBody[Response]] =
    decode(envelope).flatTap { frame =>
      started.traverse_ { start =>
        Temporal[F].monotonic.flatMap { now =>
          tap.emit(
            WireEvent.Received(
              tap.connection,
              envelope.stream,
              envelope.opcode,
              envelope.body.size,
              now - start,
              WireText.response(frame)
            )
          )
        }
      }
    }

  /** Takes a free stream id and records `reply` as waiting on it for `timeout`. When every id is
    * taken, waits (cancelably, through `poll`) until a response frees one, which counts towards the
    * timeout; fails if the connection is closed. A `ping` takes [[HeartbeatId]].
    */
  private def acquire(
      reply: Reply[F],
      timeout: FiniteDuration,
      ping: Boolean,
      poll: Poll[F]
  ): F[Short] =
    def attempt(deadline: Long, handoff: Option[Handoff[F]]): F[Short] =
      state.modify {
        case open: State.Open[F] if ping && !open.slots.contains(HeartbeatId) =>
          val (next, wake) = waitOn(open, HeartbeatId, reply, timeout, deadline)
          (next, wake.as(HeartbeatId))
        case open @ State.Open(_, _, id :: free, _, _) =>
          val (next, wake) = waitOn(open.copy(free = free), id, reply, timeout, deadline)
          (next, wake.as(id))
        case open: State.Open[F] =>
          handoff match
            // only the rare wait for an id pays for the handoff
            case None =>
              (open, Deferred[F, Either[Throwable, Short]].flatMap(d => attempt(deadline, Some(d))))
            case Some(d) =>
              val waiter       = Waiter(reply, d, timeout, deadline)
              val (next, wake) =
                wakeBy(open.copy(waiters = open.waiters.enqueue(waiter)), deadline)
              (
                next,
                wake >> poll(d.get)
                  .onCancel(abandon(reply))
                  .rethrow
                  .flatTap(arm(_, reply, timeout, deadline))
              )
        case closed @ State.Closed(cause) =>
          (closed, Temporal[F].raiseError(ConnectionClosed(remote, cause, sent = false)))
      }.flatten
    Temporal[F].monotonic.flatMap { now =>
      // a sum past the end of Long never comes
      val sum = now.toNanos + timeout.toNanos
      attempt(if timeout.toNanos > 0 && sum < now.toNanos then Never else sum, None)
    }

  /** Sets the deadline of a request that a response handed the id `id`. */
  private def arm(id: Short, reply: Reply[F], timeout: FiniteDuration, deadline: Long): F[Unit] =
    state.modify {
      case open: State.Open[F] =>
        open.slots.get(id) match
          case Some(waiting: Waiting[F]) if waiting.reply eq reply =>
            waitOn(open, id, reply, timeout, deadline)
          case _ => (open, Temporal[F].unit)
      case closed => (closed, Temporal[F].unit)
    }.flatten

  /** `open` with `reply` waiting on `id` until `deadline`, and the effect that wakes the timer. */
  private def waitOn(
      open: State.Open[F],
      id: Short,
      reply: Reply[F],
      timeout: FiniteDuration,
      deadline: Long
  ): (State.Open[F], F[Unit]) =
    val slots = open.slots.updated(id, Waiting(reply, timeout, deadline))
    wakeBy(open.copy(slots = slots), deadline)

  /** `open` with the timer looking by `deadline`, and the effect that wakes it when it would look
    * later than that.
    */
  private def wakeBy(open: State.Open[F], deadline: Long): (State.Open[F], F[Unit]) =
    if deadline >= open.timer.at then (open, Temporal[F].unit)
    else (open.copy(timer = open.timer.copy(at = deadline)), open.timer.wake.complete(()).void)

  /** Fails the requests whose deadline has passed, those still waiting for an id included, and
    * turns the ids of the others into orphans, then sleeps until the next deadline, or until a
    * request with an earlier one wakes it. One fiber does it for all requests: a timeout of its own
    * would cost each of them a race of two more fibers.
    */
  private def timeoutLoop: F[Unit] =
    (Deferred[F, Unit], Temporal[F].monotonic).flatMapN { (wake, time) =>
      val now = time.toNanos
      // not cancelable until the requests taken out of the state are told
      state.flatModify {
        case open: State.Open[F] =>
          val waiting      = open.slots.toList.collect { case (id, slot: Waiting[F]) => (id, slot) }
          val (due, later) = waiting.partition(_._2.deadline <= now)
          val (lapsed, waiters) = open.waiters.partition(_.deadline <= now)
          val at = (later.map(_._2.deadline) ++ waiters.map(_.deadline)).foldLeft(Never)(_ min _)
          val orphans = open.orphans + due.size
          val next    = open.copy(
            slots =
              due.foldLeft(open.slots)((slots, slot) => slots.updated(slot._1, Orphaned[F]())),
            orphans = orphans,
            waiters = waiters,
            timer = Timer(at, wake)
          )
          val expire = closeOver(orphans).whenA(due.nonEmpty) >>
            due.traverse_ { (_, slot) =>
              slot.reply.complete(Left(RequestTimeout(remote, slot.timeout)))
            } >>
            lapsed.toList.traverse_ { waiter =>
              waiter.handoff.complete(Left(RequestTimeout(remote, waiter.timeout)))
            }
          val sleep =
            if at == Never then wake.get
            else wake.get.timeoutTo((at - now).nanos, Temporal[F].unit)
          (next, expire.as(sleep >> timeoutLoop))
        case closed => (closed, Temporal[F].pure(Temporal[F].unit))
      }.flatten
    }

  /** Gives up a wait for an id: leaves the waiters, or, if a response already handed it an id,
    * frees that id again, since nothing was sent on it.
    */
  private def abandon(reply: Reply[F]): F[Unit] =
    state.modify {
      case open: State.Open[F] if open.waiters.exists(_.reply eq reply) =>
        (open.copy(waiters = open.waiters.filterNot(_.reply eq reply)), Temporal[F].unit)
      case open: State.Open[F] =>
        open.slots.collectFirst {
          case (id, waiting: Waiting[F]) if waiting.reply eq reply => id
        } match
          case Some(id) => freed(open, id)
          case None     => (open, Temporal[F].unit)
      case closed => (closed, Temporal[F].unit)
    }.flatten

  /** `open` once `id` is free: it goes to the longest waiting request, if any, which the returned
    * effect wakes and which then sets its deadline ([[arm]]); otherwise back to the free ids.
    * [[HeartbeatId]] goes to neither.
    */
  private def freed(open: State.Open[F], id: Short): (State.Open[F], F[Unit]) =
    if id == HeartbeatId then (open.copy(slots = open.slots - id), Temporal[F].unit)
    else
      open.waiters.dequeueOption match
        case Some((Waiter(reply, handoff, _, _), rest)) =>
          (
            open.copy(
              slots = open.slots.updated(id, Waiting(reply, Duration.Zero, Never)),
              waiters = rest
            ),
            handoff.complete(Right(id)).void
          )
        case None => (open.copy(slots = open.slots - id, free = id :: open.free), Temporal[F].unit)

  /** Queues `envelope` for the write loop, waking it if it waits for one. */
  private def send(envelope: Envelope): F[Unit] =
    outbox.modify { case Outbox(pending, writer) =>
      (Outbox(envelope :: pending, None), writer.traverse_(_.complete(())))
    }.flatten

  /** Turns the `id` of a cancelled request into an orphan, unless the response, its timeout or a
    * close already completed the request.
    */
  private def orphan(id: Short, reply: Reply[F]): F[Unit] =
    state.modify {
      case open: State.Open[F] =>
        open.slots.get(id) match
          // Compared by identity: after the response freed `id`, another request may hold it.
          case Some(waiting: Waiting[F]) if waiting.reply eq reply =>
            val orphans = open.orphans + 1
            val next = open.copy(slots = open.slots.updated(id, Orphaned[F]()), orphans = orphans)
            (next, closeOver(orphans))
          case _ => (open, Temporal[F].unit)
      case closed => (closed, Temporal[F].unit)
    }.flatten

  /** Closes the connection when `orphans` exceed `maxOrphans`. */
  private def closeOver(orphans: Int): F[Unit] =
    close(Some(TooManyOrphans(remote, orphans))).whenA(orphans > maxOrphans)

  /** Hands an incoming envelope to its request, or publishes it as an event. */
  private def dispatch(envelope: Envelope): F[Unit] =
    if envelope.stream == -1 then
      Messages.decodeResponseEnvelope(envelope).toEither match
        case Right(FrameBody(_, _, _, Response.Event(event))) =>
          tap.emit(WireEvent.ServerEvent(tap.connection, WireText.event(event))) >>
            topic.publish1(event).void
        case Right(other) =>
          Temporal[F].raiseError(
            ProtocolException(scodec.Err(s"stream -1 carried ${other.message.opcode}"))
          )
        case Left(err) => Temporal[F].raiseError(ProtocolException(err))
    else
      // not cancelable: a request taken out of the state must get its response
      state.flatModify {
        case open @ State.Open(slots, orphans, _, _, _) =>
          slots.get(envelope.stream) match
            case Some(waiting: Waiting[F]) =>
              val (next, wake) = freed(open, envelope.stream)
              (next, waiting.reply.complete(Right(envelope)) >> wake)
            case Some(Orphaned()) =>
              val (next, wake) = freed(open.copy(orphans = orphans - 1), envelope.stream)
              val late         = WireEvent.Late(
                tap.connection,
                envelope.stream,
                envelope.opcode,
                envelope.body.size
              )
              (next, tap.emit(late) >> wake)
            case None =>
              (
                open,
                Temporal[F].raiseError(
                  ProtocolException(
                    scodec.Err(s"response on stream ${envelope.stream}, which has no request")
                  )
                )
              )
        case closed => (closed, Temporal[F].unit)
      }

  /** Decodes a response frame in the caller's fiber, so a bad body fails only its request. */
  private def decode(envelope: Envelope): F[FrameBody[Response]] =
    Messages
      .decodeResponseEnvelope(envelope)
      .fold(err => Temporal[F].raiseError(ProtocolException(err)), _.pure[F])

  /** Reads until the transport ends or fails, then closes. */
  private def readLoop: F[Unit] =
    // chunk by chunk: a step of the stream for each response costs more than handing it over
    transport.incoming.chunks
      .foreach { envelopes =>
        Temporal[F].monotonic.flatMap(lastRead.set) >> envelopes.traverse_(dispatch)
      }
      .compile
      .drain
      .attempt
      .flatMap {
        case Right(())   => close(Some(new java.io.EOFException(s"$remote closed the connection")))
        case Left(cause) => close(Some(cause))
      }

  /** Writes everything queued at once, in the order sent, until a write fails, then closes. */
  private def writeLoop: F[Unit] =
    lazy val queued: F[Chunk[Envelope]] =
      Deferred[F, Unit].flatMap { wake =>
        outbox.modify {
          case Outbox(Nil, _)     => (Outbox(Nil, Some(wake)), wake.get >> queued)
          case Outbox(pending, _) => (Outbox(Nil, None), Chunk.from(pending.reverse).pure[F])
        }.flatten
      }
    queued
      .flatMap(transport.write)
      .foreverM[Unit]
      .handleErrorWith(cause => close(Some(cause)))

private[hognose] object Multiplexer:

  /** The most requests at once: stream ids go from 0 to 32767 (spec §2.3), the last one is
    * [[HeartbeatId]].
    */
  val MaxStreams: Int = 32767

  /** The stream id of heartbeats, which no other request gets. */
  private val HeartbeatId: Short = Short.MaxValue

  /** Where the response to a request goes, or the failure that ends it. */
  private type Reply[F[_]] = Deferred[F, Either[Throwable, Envelope]]

  /** Where a request waiting for a stream id gets one, or the close or timeout that ends the wait.
    */
  private type Handoff[F[_]] = Deferred[F, Either[Throwable, Short]]

  /** What a used stream id is waiting for. */
  private sealed trait Slot[F[_]]

  /** A request waits for the response on this id until `deadline`, in nanoseconds of the monotonic
    * clock: `timeout` after it was made.
    */
  private final case class Waiting[F[_]](
      reply: Reply[F],
      timeout: FiniteDuration,
      deadline: Long
  ) extends Slot[F]

  /** The deadline that never comes. */
  private val Never: Long = Long.MaxValue

  /** When the fiber that times requests out looks at them next, and what wakes it before. */
  private final case class Timer[F[_]](at: Long, wake: Deferred[F, Unit])

  /** The request gave up (timeout or cancel); the id is reused once the late response arrives. */
  private final case class Orphaned[F[_]]() extends Slot[F]

  /** A request waiting for a stream id, because all are in use, at most until `deadline`. */
  private final case class Waiter[F[_]](
      reply: Reply[F],
      handoff: Handoff[F],
      timeout: FiniteDuration,
      deadline: Long
  )

  /** @param free
    *   the unused ids; when it is empty, `waiters` are served in order as ids are freed.
    */
  private enum State[F[_]]:
    case Open(
        slots: Map[Short, Slot[F]],
        orphans: Int,
        free: List[Short],
        waiters: Queue[Waiter[F]],
        timer: Timer[F]
    )
    case Closed(cause: Option[Throwable])

  /** Envelopes not yet written, newest first, and the write loop if it waits for one. */
  private final case class Outbox[F[_]](pending: List[Envelope], writer: Option[Deferred[F, Unit]])

  /** Starts reading and writing on `transport`. Releasing the resource closes the connection
    * (`None` cause) and stops both loops; it does not close the socket, which belongs to the
    * caller.
    *
    * @param maxInFlight
    *   how many requests may wait for a response at once, 1 to [[MaxStreams]]; further requests
    *   wait for a free id, within their timeout.
    * @param tap
    *   where frames and the close are reported; see [[hognose.core.WireListener]].
    */
  def apply[F[_]: Temporal](
      transport: FrameTransport[F],
      remote: SocketAddress[IpAddress],
      defaultTimeout: FiniteDuration,
      maxInFlight: Int,
      maxOrphans: Int,
      tap: WireTap[F] = WireTap.disabled[F]
  ): Resource[F, Multiplexer[F]] =
    val ids = math.max(1, math.min(maxInFlight, MaxStreams))
    for
      wake <- Resource.eval(Deferred[F, Unit])
      open = State.Open[F](
        Map.empty,
        0,
        List.tabulate(ids)(_.toShort),
        Queue.empty,
        Timer(Never, wake)
      )
      state        <- Resource.eval(Ref.of[F, State[F]](open))
      outbox       <- Resource.eval(Ref.of[F, Outbox[F]](Outbox(Nil, None)))
      topic        <- Resource.eval(Topic[F, EventBody])
      now          <- Resource.eval(Temporal[F].monotonic)
      lastRead     <- Resource.eval(Ref.of[F, FiniteDuration](now))
      closedSignal <- Resource.eval(Deferred[F, Option[Throwable]])
      mux = new Multiplexer[F](
        remote,
        transport,
        state,
        outbox,
        topic,
        lastRead,
        closedSignal,
        defaultTimeout,
        maxOrphans,
        tap
      )
      _ <- Resource.onFinalize(mux.close(None) >> topic.close.void)
      _ <- mux.readLoop.background
      _ <- mux.writeLoop.background
      _ <- mux.timeoutLoop.background
    yield mux
