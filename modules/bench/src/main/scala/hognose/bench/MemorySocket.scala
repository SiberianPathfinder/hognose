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

package hognose.bench

import cats.effect.{Deferred, IO, Ref}
import cats.syntax.all.*
import com.comcast.ip4s.*
import fs2.{Chunk, Pipe, Stream}
import fs2.io.net.{Socket, SocketOption}
import scodec.bits.ByteVector

/** One end of a socket in memory: it reads what the other end wrote, at most `readSize` bytes per
  * read, as a TCP socket returns whatever has arrived. Only reading and writing work: `readN`
  * fails, ending input or output does nothing, and there are no options.
  */
final class MemorySocket private (
    in: MemorySocket.Buffer,
    out: MemorySocket.Buffer,
    readSize: Int
) extends Socket[IO]:

  def address: GenSocketAddress     = MemorySocket.Address
  def peerAddress: GenSocketAddress = MemorySocket.Address

  def supportedOptions: IO[Set[SocketOption.Key[?]]]             = IO.pure(Set.empty)
  def getOption[A](key: SocketOption.Key[A]): IO[Option[A]]      = IO.pure(None)
  def setOption[A](key: SocketOption.Key[A], value: A): IO[Unit] = IO.unit

  def read(maxBytes: Int): IO[Option[Chunk[Byte]]] = in.take(maxBytes)

  def readN(numBytes: Int): IO[Chunk[Byte]] =
    IO.raiseError(new UnsupportedOperationException("readN on a MemorySocket"))

  def reads: Stream[IO, Byte] = Stream.repeatEval(read(readSize)).unNoneTerminate.unchunks

  def endOfInput: IO[Unit]  = IO.unit
  def endOfOutput: IO[Unit] = IO.unit

  def write(bytes: Chunk[Byte]): IO[Unit] = out.append(bytes.toByteVector)

  def writes: Pipe[IO, Byte, Nothing] = _.chunks.foreach(write)

  def isOpen: IO[Boolean]                         = IO.pure(true)
  def localAddress: IO[SocketAddress[IpAddress]]  = IO.pure(MemorySocket.Address)
  def remoteAddress: IO[SocketAddress[IpAddress]] = IO.pure(MemorySocket.Address)

object MemorySocket:

  /** What a TCP read returns at most, as fs2 reads a socket. */
  final val ReadSize = 8192

  /** The address both ends report. */
  val Address: SocketAddress[IpAddress] = SocketAddress(ip"127.0.0.1", port"9042")

  /** Two connected ends: what one writes, the other reads. */
  def pair(readSize: Int = ReadSize): IO[(MemorySocket, MemorySocket)] =
    (Buffer.open(ByteVector.empty, closed = false), Buffer.open(ByteVector.empty, closed = false))
      .mapN { (toFirst, toSecond) =>
        (
          new MemorySocket(toFirst, toSecond, readSize),
          new MemorySocket(toSecond, toFirst, readSize)
        )
      }

  /** An end that reads `bytes` and then the end of input; what it writes is dropped. */
  def preloaded(bytes: ByteVector, readSize: Int = ReadSize): IO[MemorySocket] =
    (Buffer.open(bytes, closed = true), Buffer.open(ByteVector.empty, closed = true)).mapN {
      (in, out) => new MemorySocket(in, out, readSize)
    }

  /** Bytes in one direction, and the reader waiting for them, if any. Once `closed`, a reader that
    * finds no bytes gets the end of input, and appended bytes are dropped.
    */
  private final case class State(
      bytes: ByteVector,
      closed: Boolean,
      waiting: Option[Deferred[IO, Unit]]
  )

  private final class Buffer(state: Ref[IO, State]):

    /** Up to `max` of the bytes there, waiting for some when there are none. */
    def take(max: Int): IO[Option[Chunk[Byte]]] =
      Deferred[IO, Unit].flatMap { arrived =>
        state.modify {
          case s @ State(bytes, _, _) if bytes.nonEmpty =>
            (
              s.copy(bytes = bytes.drop(max.toLong)),
              IO.pure(Some(Chunk.byteVector(bytes.take(max.toLong))))
            )
          case s @ State(_, true, _) => (s, IO.pure(None))
          case s                     => (s.copy(waiting = Some(arrived)), arrived.get >> take(max))
        }.flatten
      }

    def append(bytes: ByteVector): IO[Unit] =
      state
        .modify {
          case s @ State(_, true, _)      => (s, None)
          case State(pending, _, waiting) => (State(pending ++ bytes, false, None), waiting)
        }
        .flatMap(_.traverse_(_.complete(())))

  private object Buffer:
    def open(bytes: ByteVector, closed: Boolean): IO[Buffer] =
      Ref.of[IO, State](State(bytes, closed, None)).map(new Buffer(_))
