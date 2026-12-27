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

import cats.effect.{Deferred, IO, Resource}
import cats.syntax.all.*
import com.comcast.ip4s.*
import fs2.io.net.Network
import munit.CatsEffectSuite
import scodec.Attempt
import scodec.bits.ByteVector
import hognose.core.{
  ConnectionClosed,
  RequestTimeout,
  TooManyOrphans,
  WireEvent,
  WireListener,
  WireTap
}
import hognose.core.testkit.{MockPeer, MockServer, Received}
import hognose.protocol.{Consistency, ProtocolException, ProtocolVersion}
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.frame.{Direction, Envelope, Flags, FrameBody, Opcode}
import hognose.protocol.message.{
  ChangeType,
  ErrorBody,
  ErrorKind,
  EventBody,
  Messages,
  QueryParameters,
  Request,
  Response,
  ResultBody,
  RowsMetadata,
  SchemaChange,
  SchemaTarget,
  StatusChangeType,
  TopologyChangeType
}

import scala.concurrent.duration.*

/** The request multiplexer over a real socket, against [[MockServer]]: stream ids, orphans, events,
  * closing, and v5 framing end to end.
  */
class MultiplexerSuite extends CatsEffectSuite:

  override val munitIOTimeout: Duration = 60.seconds

  /** Upper bound of every test body, so that a hang in the multiplexer fails the test. */
  private val guard: FiniteDuration = 30.seconds

  private val defaultTimeout: FiniteDuration = 5.seconds

  /** How long a test waits to see that the server receives nothing. */
  private val settle: FiniteDuration = 300.millis

  private val first: EventBody =
    EventBody.TopologyChange(
      TopologyChangeType.NewNode,
      SocketAddress[IpAddress](ip"10.0.0.1", port"9042")
    )

  private val second: EventBody =
    EventBody.StatusChange(
      StatusChangeType.Down,
      SocketAddress[IpAddress](ip"10.0.0.2", port"9042")
    )

  private val third: EventBody =
    EventBody.SchemaChanged(SchemaChange(ChangeType.Created, SchemaTarget.Keyspace("ks")))

  private def within[A](test: IO[A]): IO[A] = test.timeout(guard)

  private def texts(count: Int): List[String] = (0 until count).toList.map(i => s"q$i")

  private def query(text: String): Request =
    Request.Query(text, QueryParameters(Consistency.One))

  /** The reply the mock server gives to a QUERY with `text`: a SetKeyspace carrying the text. */
  private def echo(text: String): Response = Response.Result(ResultBody.SetKeyspace(text))

  /** Answers a QUERY with [[echo]] of its text, so each caller can tell its own reply. */
  private def answer(peer: MockPeer, received: Received): IO[Unit] =
    received.request match
      case Request.Query(text, _) => peer.respond(received, echo(text))
      case other                  =>
        IO.raiseError(new IllegalStateException(s"expected a QUERY, got ${other.opcode}"))

  private def checkReply(text: String, body: FrameBody[Response]): IO[Unit] =
    IO(assertEquals(body.message, echo(text)))

  private def checkReplies(replies: List[(String, FrameBody[Response])]): IO[Unit] =
    replies.traverse_ { case (text, body) => checkReply(text, body) }

  /** A multiplexer over a fresh connection to `server`. */
  private def multiplexed(
      server: MockServer,
      maxInFlight: Int,
      maxOrphans: Int = 8,
      timeout: FiniteDuration = defaultTimeout,
      maxBodySize: Int = Envelope.DefaultMaxBodySize,
      tap: WireTap[IO] = WireTap.disabled[IO]
  ): Resource[IO, Multiplexer[IO]] =
    for
      socket    <- Network[IO].connect(server.address)
      transport <- Resource.eval(FrameTransport(socket, maxBodySize))
      remote = SocketAddress[IpAddress](ip"127.0.0.1", server.address.port)
      mux <- Multiplexer(transport, remote, timeout, maxInFlight, maxOrphans, tap)
    yield mux

  private def attempt[A](result: Attempt[A]): IO[A] =
    result.fold(err => IO.raiseError(ProtocolException(err)), IO.pure)

  /** The cause a connection close handed to a request, if `result` is that failure. */
  private def closeCause(result: Either[Throwable, Any]): Option[Throwable] =
    result match
      case Left(ConnectionClosed(_, cause, _)) => cause
      case _                                   => None

  private def isProtocolCause(cause: Option[Throwable]): Boolean =
    cause match
      case Some(_: ProtocolException) => true
      case _                          => false

  private def isRequestTimeout(result: Either[Throwable, Any]): Boolean =
    result match
      case Left(_: RequestTimeout) => true
      case _                       => false

  /** Starts one QUERY per text at once. The server receives all of them, then answers them in the
    * order `order` picks, with `reply`. Returns what the server received, and each caller's reply
    * with the text it sent.
    */
  private def concurrentQueries(
      mux: Multiplexer[IO],
      peer: MockPeer,
      queryTexts: List[String],
      order: List[Received] => List[Received],
      version: ProtocolVersion = V4,
      reply: (MockPeer, Received) => IO[Unit] = answer
  ): IO[(List[Received], List[(String, FrameBody[Response])])] =
    val clients = queryTexts.parTraverse { text =>
      mux.exchange(query(text), version).map(body => (text, body))
    }
    val server = queryTexts
      .traverse(_ => peer.nextRequest())
      .flatMap { received =>
        order(received).traverse_(r => reply(peer, r)).as(received)
      }
    (server, clients).parTupled

  /** One QUERY at a time: sends `text`, takes it at the server, answers it. */
  private def roundTrip(
      mux: Multiplexer[IO],
      peer: MockPeer,
      text: String
  ): IO[(Received, FrameBody[Response])] =
    for
      pending  <- mux.exchange(query(text), V4).start
      received <- peer.nextRequest()
      _        <- answer(peer, received)
      body     <- pending.joinWithNever
    yield (received, body)

  test("100 concurrent requests answered in reverse order each reach their own caller") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 128).use { mux =>
          for
            peer <- server.nextPeer()
            pair <- concurrentQueries(mux, peer, texts(100), _.reverse)
            (_, replies) = pair
            _ <- IO(assertEquals(replies.size, 100))
            _ <- checkReplies(replies)
          yield ()
        }
      }
    }
  }

  test("100 concurrent requests answered in shuffled order each reach their own caller") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 128).use { mux =>
          for
            peer <- server.nextPeer()
            pair <- concurrentQueries(
              mux,
              peer,
              texts(100),
              received => new scala.util.Random(42).shuffle(received)
            )
            (_, replies) = pair
            _ <- IO(assertEquals(replies.size, 100))
            _ <- checkReplies(replies)
          yield ()
        }
      }
    }
  }

  test("in-flight stream ids are distinct, and ids are reused after completion") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 4).use { mux =>
          for
            peer <- server.nextPeer()
            pair <- concurrentQueries(mux, peer, texts(4), identity)
            (seen, replies) = pair
            _ <- checkReplies(replies)
            _ <- IO(assertEquals(seen.map(_.stream).distinct.size, 4))
            // twelve requests one after another can only be served with the four ids
            sequential <- texts(12).traverse(text => roundTrip(mux, peer, text).map(text -> _))
            streams = sequential.map { case (_, (received, _)) => received.stream }
            _ <- IO(assertEquals(streams.size, 12))
            _ <- IO(
              assert(
                streams.forall(id => id >= 0 && id < 4),
                s"streams outside the four ids: $streams"
              )
            )
            _ <- sequential.traverse_ { case (text, (_, body)) => checkReply(text, body) }
          yield ()
        }
      }
    }
  }

  test("with maxInFlight = 2 a third request waits until one of the first two is answered") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 2).use { mux =>
          for
            peer    <- server.nextPeer()
            pending <- texts(3).traverse(text => mux.exchange(query(text), V4).start.map(text -> _))
            r1      <- peer.nextRequest()
            r2      <- peer.nextRequest()
            held    <- peer.nextRequest(settle).attempt
            _       <- IO(assert(held.isLeft, "a third request was sent while two were in flight"))
            _       <- answer(peer, r1)
            r3      <- peer.nextRequest()
            _       <- answer(peer, r2)
            _       <- answer(peer, r3)
            replies <- pending.traverse { case (text, fiber) =>
              fiber.joinWithNever.map(body => (text, body))
            }
            _ <- checkReplies(replies)
          yield ()
        }
      }
    }
  }

  test("a request cancelled while it waits for an id leaves no claim on the next free id") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 1).use { mux =>
          for
            peer      <- server.nextPeer()
            first     <- mux.exchange(query("first"), V4).start
            r1        <- peer.nextRequest()
            abandoned <- mux.exchange(query("abandoned"), V4).start
            held      <- peer.nextRequest(settle).attempt
            _         <- IO(assert(held.isLeft, "a second request was sent with one id"))
            _         <- abandoned.cancel
            outcome   <- abandoned.join
            _         <- IO(assert(outcome.isCanceled, "the cancelled request did not cancel"))
            third     <- mux.exchange(query("third"), V4).start
            _         <- answer(peer, r1)
            _         <- first.joinWithNever.flatMap(checkReply("first", _))
            // the freed id goes to the third request: the abandoned one is not waiting any more
            r3 <- peer.nextRequest()
            _  <- IO(assertEquals(r3.request, query("third")))
            _  <- IO(assertEquals(r3.stream, r1.stream))
            _  <- answer(peer, r3)
            _  <- third.joinWithNever.flatMap(checkReply("third", _))
          yield ()
        }
      }
    }
  }

  test("the connection closing fails a request still waiting for an id") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 1).use { mux =>
          for
            peer     <- server.nextPeer()
            sent     <- mux.exchange(query("sent"), V4).attempt.start
            _        <- peer.nextRequest()
            queued   <- mux.exchange(query("queued"), V4).attempt.start
            held     <- peer.nextRequest(settle).attempt
            _        <- IO(assert(held.isLeft, "a second request was sent with one id"))
            _        <- peer.close
            outcomes <- List(sent, queued).traverse(_.joinWithNever)
            _        <- outcomes.traverse_ { o =>
              IO(assert(closeCause(o).isDefined, s"expected ConnectionClosed with a cause, got $o"))
            }
          yield ()
        }
      }
    }
  }

  test("a timed-out id stays unused until its late response, which reaches nobody") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 1, timeout = 300.millis).use { mux =>
          for
            peer     <- server.nextPeer()
            timedOut <- mux.exchange(query("first"), V4).attempt
            _        <- IO(assert(isRequestTimeout(timedOut), s"expected a timeout, got $timedOut"))
            r1       <- peer.nextRequest()
            second   <- mux
              .exchange(query("second"), V4, RequestOptions(timeout = Some(defaultTimeout)))
              .start
            held <- peer.nextRequest(settle).attempt
            _    <- IO(assert(held.isLeft, "the second request was sent before the late answer"))
            _    <- peer.respond(r1, echo("late"))
            r2   <- peer.nextRequest()
            _    <- IO(assertEquals(r2.stream, r1.stream))
            _    <- answer(peer, r2)
            body <- second.joinWithNever
            _    <- checkReply("second", body)
          yield ()
        }
      }
    }
  }

  test("requests time out by their own timeouts, a shorter one sent after a longer one first") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 4, timeout = 1.minute).use { mux =>
          def timed(text: String, timeout: FiniteDuration) =
            mux.exchange(query(text), V4, RequestOptions(timeout = Some(timeout))).attempt.timed
          for
            peer   <- server.nextPeer()
            long   <- mux.exchange(query("long"), V4).start
            r1     <- peer.nextRequest()
            middle <- timed("middle", 600.millis).start
            _      <- peer.nextRequest()
            short  <- timed("short", 200.millis)
            _      <- IO(assert(isRequestTimeout(short._2), s"got ${short._2}"))
            _      <- IO(assert(short._1 >= 200.millis && short._1 < 600.millis, short._1))
            // the timer goes on after a timeout
            second <- middle.joinWithNever
            _      <- IO(assert(isRequestTimeout(second._2), s"got ${second._2}"))
            _      <- IO(assert(second._1 >= 600.millis, second._1))
            _      <- answer(peer, r1)
            body   <- long.joinWithNever
            _      <- checkReply("long", body)
          yield ()
        }
      }
    }
  }

  test("the timeout of a request includes its wait for an id, before and after it gets one") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 1, timeout = 1.minute).use { mux =>
          def timed(text: String) =
            mux
              .exchange(query(text), V4, RequestOptions(timeout = Some(600.millis)))
              .attempt
              .timed
          for
            peer  <- server.nextPeer()
            first <- mux.exchange(query("first"), V4).start
            r1    <- peer.nextRequest()
            never <- timed("never sent")
            _     <- IO(assert(isRequestTimeout(never._2), s"got ${never._2}"))
            sent  <- timed("sent late").start
            _     <- IO.sleep(300.millis)
            _     <- answer(peer, r1)
            _     <- first.joinWithNever
            r2    <- peer.nextRequest()
            _     <- IO(assertEquals(r2.request, query("sent late")))
            late  <- sent.joinWithNever
            _     <- IO(assert(isRequestTimeout(late._2), s"got ${late._2}"))
            _     <- IO(assert(late._1 < 850.millis, s"timed out after ${late._1}"))
            // the id comes back with the late response, and the lapsed request left no claim on it
            _     <- answer(peer, r2)
            third <- mux.exchange(query("third"), V4).start
            r3    <- peer.nextRequest()
            _     <- answer(peer, r3)
            body  <- third.joinWithNever
            _     <- checkReply("third", body)
          yield ()
        }
      }
    }
  }

  test("a request over maxBodySize fails alone, and the connection goes on") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 8, maxBodySize = 1000).use { mux =>
          for
            peer    <- server.nextPeer()
            waiting <- mux.exchange(query("a"), ProtocolVersion.V4).start
            first   <- peer.nextRequest()
            large   <- mux.exchange(query("x" * 2000), ProtocolVersion.V4).attempt
            _       <- answer(peer, first)
            reply   <- waiting.joinWithNever
            _       <- checkReply("a", reply)
          yield assert(large.left.exists(_.isInstanceOf[ProtocolException]), large)
        }
      }
    }
  }

  test("a heartbeat does not wait for the ids that requests hold, nor give them its own") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 1).use { mux =>
          for
            peer   <- server.nextPeer()
            first  <- mux.exchange(query("first"), V4).start
            r1     <- peer.nextRequest()
            second <- mux.exchange(query("second"), V4).start
            ping   <- mux.heartbeat(V4, defaultTimeout).start
            r2     <- peer.nextRequest()
            _      <- IO(assertEquals(r2.request, Request.Options))
            _      <- peer.respond(r2, Response.Supported(Map.empty))
            _      <- ping.joinWithNever
            held   <- peer.nextRequest(settle).attempt
            _      <- IO(assert(held.isLeft, s"got $held"))
            _      <- answer(peer, r1)
            _      <- first.joinWithNever
            r3     <- peer.nextRequest()
            _      <- answer(peer, r3)
            body   <- second.joinWithNever
            _      <- checkReply("second", body)
          yield ()
        }
      }
    }
  }

  test("three timed-out requests with maxOrphans = 2 close the connection") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 3, maxOrphans = 2, timeout = 200.millis).use { mux =>
          for
            peer     <- server.nextPeer()
            pending  <- texts(3).traverse(text => mux.exchange(query(text), V4).attempt.start)
            _        <- List.fill(3)(peer.nextRequest()).sequence
            outcomes <- pending.traverse(_.joinWithNever)
            _        <- outcomes.traverse_(o => IO(assert(isRequestTimeout(o), s"got $o")))
            closed   <- mux.closed
            _        <- IO(assertEquals(closed, Some(TooManyOrphans(mux.remote, 3))))
            later    <- mux.exchange(query("later"), V4).attempt
            _        <- IO(
              assert(
                closeCause(later).exists {
                  case TooManyOrphans(_, _) => true
                  case _                    => false
                },
                s"expected TooManyOrphans as the cause, got $later"
              )
            )
          yield ()
        }
      }
    }
  }

  test("cancelling a waiting request orphans its id, and the late response frees it") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 1).use { mux =>
          for
            peer      <- server.nextPeer()
            abandoned <- mux.exchange(query("abandoned"), V4).start
            r1        <- peer.nextRequest()
            _         <- abandoned.cancel
            outcome   <- abandoned.join
            _         <- IO(assert(outcome.isCanceled, "the cancelled request did not cancel"))
            second    <- mux.exchange(query("second"), V4).start
            held      <- peer.nextRequest(settle).attempt
            _    <- IO(assert(held.isLeft, "the second request was sent before the late answer"))
            _    <- peer.respond(r1, echo("late"))
            r2   <- peer.nextRequest()
            _    <- IO(assertEquals(r2.stream, r1.stream))
            _    <- answer(peer, r2)
            body <- second.joinWithNever
            _    <- checkReply("second", body)
          yield ()
        }
      }
    }
  }

  test("the server closing the connection fails every waiting request with its cause") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 4).use { mux =>
          for
            peer     <- server.nextPeer()
            pending  <- texts(3).traverse(text => mux.exchange(query(text), V4).attempt.start)
            _        <- List.fill(3)(peer.nextRequest()).sequence
            _        <- peer.close
            outcomes <- pending.traverse(_.joinWithNever)
            _        <- outcomes.traverse_ { o =>
              IO(assert(closeCause(o).isDefined, s"expected ConnectionClosed with a cause, got $o"))
            }
            closed <- mux.closed
            _      <- IO(assert(closed.isDefined, "closed did not report a cause"))
            later  <- mux.exchange(query("later"), V4).attempt
            _      <- IO(assert(closeCause(later).isDefined, s"later request got $later"))
          yield ()
        }
      }
    }
  }

  test("garbage bytes from the server close the connection with a ProtocolException") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 4).use { mux =>
          for
            peer    <- server.nextPeer()
            pending <- mux.exchange(query("waiting"), V4).attempt.start
            _       <- peer.nextRequest()
            // version byte 0x7f is no protocol version, so the first header cannot decode
            _       <- peer.writeRaw(ByteVector(0x7f, 0, 0, 0, 1, 0, 0, 0, 0))
            outcome <- pending.joinWithNever
            _       <- IO(assert(isProtocolCause(closeCause(outcome)), s"got $outcome"))
            closed  <- mux.closed
            _       <- IO(assert(isProtocolCause(closed), s"closed reported $closed"))
          yield ()
        }
      }
    }
  }

  test("a response on a stream with no request closes the connection with a ProtocolException") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 4).use { mux =>
          for
            peer    <- server.nextPeer()
            pending <- mux.exchange(query("waiting"), V4).attempt.start
            _       <- peer.nextRequest()
            stray   <- attempt(
              Messages.responseEnvelope(
                V4,
                5,
                FrameBody[Response](Response.Result(ResultBody.Void))
              )
            )
            _       <- peer.writeEnvelopes(List(stray))
            outcome <- pending.joinWithNever
            _       <- IO(assert(isProtocolCause(closeCause(outcome)), s"got $outcome"))
            closed  <- mux.closed
            _       <- IO(assert(isProtocolCause(closed), s"closed reported $closed"))
          yield ()
        }
      }
    }
  }

  test("server events reach a subscriber in order, around unaffected responses") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 4)
          .flatMap(mux => mux.eventSubscription.map((mux, _)))
          .use { case (mux, subscription) =>
            for
              peer     <- server.nextPeer()
              events   <- subscription.take(3).compile.toList.start
              pending  <- mux.exchange(query("between"), V4).start
              received <- peer.nextRequest()
              _        <- peer.sendEvent(first, V4)
              _        <- answer(peer, received)
              _        <- peer.sendEvent(second, V4)
              _        <- peer.sendEvent(third, V4)
              body     <- pending.joinWithNever
              _        <- checkReply("between", body)
              seen     <- events.joinWithNever
              _        <- IO(assertEquals(seen, List(first, second, third)))
              after    <- roundTrip(mux, peer, "after")
              _        <- checkReply("after", after._2)
            yield ()
          }
      }
    }
  }

  test("an ERROR response is returned as a value, and the connection stays usable") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 4).use { mux =>
          val error = Response.Error(ErrorBody(ErrorKind.Invalid, "unconfined table"))
          for
            peer     <- server.nextPeer()
            pending  <- mux.exchange(query("bad"), V4).start
            received <- peer.nextRequest()
            _        <- peer.respond(received, error)
            body     <- pending.joinWithNever
            _        <- IO(assertEquals(body.message, error))
            after    <- roundTrip(mux, peer, "after")
            _        <- checkReply("after", after._2)
          yield ()
        }
      }
    }
  }

  test("a response body that does not decode fails only its request") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 4).use { mux =>
          for
            peer     <- server.nextPeer()
            pending  <- mux.exchange(query("garbled"), V4).attempt.start
            received <- peer.nextRequest()
            // a RESULT whose kind 0x99 is unknown
            garbled = Envelope(
              V4,
              Direction.Response,
              Flags.empty,
              received.stream,
              Opcode.Result,
              ByteVector(0, 0, 0, 0x99)
            )
            _       <- peer.writeEnvelopes(List(garbled))
            outcome <- pending.joinWithNever
            _       <- IO(assert(outcome.left.toOption.exists(_.isInstanceOf[ProtocolException])))
            after   <- roundTrip(mux, peer, "after")
            _       <- checkReply("after", after._2)
          yield ()
        }
      }
    }
  }

  test("releasing the multiplexer fails waiting requests and closes with no cause") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 4).allocated.flatMap { case (mux, release) =>
          for
            peer    <- server.nextPeer()
            pending <- mux.exchange(query("waiting"), V4).attempt.start
            _       <- peer.nextRequest()
            _       <- release
            outcome <- pending.joinWithNever
            _       <- IO(assertEquals(outcome, Left(ConnectionClosed(mux.remote, None))))
            closed  <- mux.closed
            _       <- IO(assertEquals(closed, None))
          yield ()
        }
      }
    }
  }

  /** A tap whose listener stops at the first event `at` until `gate` opens; `reached` tells. */
  private def stopping(
      reached: Deferred[IO, Unit],
      gate: Deferred[IO, Unit]
  )(at: PartialFunction[WireEvent, Unit]): IO[WireTap[IO]] =
    WireTap(Some(WireListener[IO] { event =>
      (reached.complete(()) *> gate.get).whenA(at.isDefinedAt(event))
    }))

  test("a close that is cancelled halfway still fails the waiting requests") {
    within {
      (MockServer.resource, Resource.eval((IO.deferred[Unit], IO.deferred[Unit]).tupled)).tupled
        .use { case (server, (reached, gate)) =>
          stopping(reached, gate) { case WireEvent.Closed(_, _) => () }.flatMap { tap =>
            multiplexed(server, maxInFlight = 4, tap = tap).use { mux =>
              for
                peer    <- server.nextPeer()
                pending <- mux.exchange(query("waiting"), V4).attempt.start
                _       <- peer.nextRequest()
                closing <- mux.close(None).start
                _       <- reached.get
                cancel  <- closing.cancel.start
                _       <- IO.sleep(100.millis)
                _       <- gate.complete(())
                _       <- cancel.join
                outcome <- pending.joinWithNever.timeout(2.seconds)
              yield assertEquals(outcome, Left(ConnectionClosed(mux.remote, None)))
            }
          }
        }
    }
  }

  test("a release while a freed id is handed over still ends the request waiting for it") {
    within {
      (MockServer.resource, Resource.eval((IO.deferred[Unit], IO.deferred[Unit]).tupled)).tupled
        .use { case (server, (reached, gate)) =>
          stopping(reached, gate) { case WireEvent.Late(_, _, _, _) => () }.flatMap { tap =>
            multiplexed(server, maxInFlight = 1, tap = tap).allocated.flatMap { (mux, release) =>
              for
                peer  <- server.nextPeer()
                late  <- mux.exchange(query("late"), V4).timeoutTo(200.millis, IO.none).start
                first <- peer.nextRequest()
                _     <- late.join
                // the only id is an orphan's, so this one waits for it
                pending   <- mux.exchange(query("waiting"), V4).attempt.start
                _         <- IO.sleep(settle)
                _         <- answer(peer, first)
                _         <- reached.get
                releasing <- release.start
                _         <- IO.sleep(100.millis)
                _         <- gate.complete(())
                _         <- releasing.join
                outcome   <- pending.joinWithNever.timeout(2.seconds)
              yield assert(outcome.left.exists(_.isInstanceOf[ConnectionClosed]), outcome)
            }
          }
        }
    }
  }

  test("ConnectionClosed tells whether the request was sent") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 1).use { mux =>
          for
            peer    <- server.nextPeer()
            sent    <- mux.exchange(query("sent"), V4).attempt.start
            _       <- peer.nextRequest()
            waiting <- mux.exchange(query("waiting for an id"), V4).attempt.start
            _       <- IO.sleep(settle)
            _       <- mux.close(None)
            results <- List(sent, waiting).traverse(_.joinWithNever)
            after   <- mux.exchange(query("after"), V4).attempt
          yield assertEquals(
            results :+ after,
            List(true, false, false).map(s => Left(ConnectionClosed(mux.remote, None, s)))
          )
        }
      }
    }
  }

  test("a request that cannot be encoded fails at once and does not leak its id") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 1).use { mux =>
          for
            peer    <- server.nextPeer()
            refused <- mux.exchange(Request.Prepare("x", Some("ks")), V4).attempt
            _       <- IO(assert(refused.left.toOption.exists(_.isInstanceOf[ProtocolException])))
            // the next request gets the only id, and the server sees it first: nothing was sent
            after <- roundTrip(mux, peer, "after")
            _     <- IO(assertEquals(after._1.request, query("after")))
            _     <- checkReply("after", after._2)
          yield ()
        }
      }
    }
  }

  test("v5 end to end: handshake through the multiplexer, then 50 concurrent QUERYs") {
    within {
      MockServer.resource.use { server =>
        multiplexed(server, maxInFlight = 64).use { mux =>
          val bigRows = Response.Result(
            ResultBody.Rows(
              RowsMetadata(1, None, None),
              Vector(Vector(Some(ByteVector.fill(200L * 1024)(0x61))))
            )
          )
          // one reply larger than a v5 segment, so it is fragmented
          val reply: (MockPeer, Received) => IO[Unit] = (peer, received) =>
            received.request match
              case Request.Query("q25", _) => peer.respond(received, bigRows)
              case _                       => answer(peer, received)

          for
            peer       <- server.nextPeer()
            negotiated <- (
              for
                options <- mux.exchange(Request.Options, V4)
                ready   <- mux.exchange(Request.Startup(Request.DefaultStartupOptions), V5)
              yield (options, ready),
              peer.handshake()
            ).parTupled
            ((options, ready), version) = negotiated
            _      <- IO(assertEquals(version, V5))
            _      <- IO(assertEquals(options.message.opcode, Opcode.Supported))
            _      <- IO(assertEquals(ready.message, Response.Ready))
            framed <- peer.isFramed
            _      <- IO(assert(framed, "the server did not switch to v5 framing"))
            pair   <- concurrentQueries(mux, peer, texts(50), identity, version = V5, reply)
            (_, replies) = pair
            _ <- IO(assertEquals(replies.size, 50))
            _ <- replies.traverse_ { case (text, body) =>
              if text == "q25" then IO(assertEquals(body.message, bigRows))
              else checkReply(text, body)
            }
          yield ()
        }
      }
    }
  }
