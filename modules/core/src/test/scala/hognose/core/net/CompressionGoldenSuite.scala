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

import cats.effect.IO
import cats.syntax.all.*
import com.comcast.ip4s.*
import fs2.Chunk
import fs2.io.net.{Network, Socket}
import scodec.Attempt
import scodec.bits.ByteVector
import hognose.core.Compression
import hognose.protocol.ProtocolException
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.frame.{Direction, Envelope, Flags, Lz4, Opcode, Segment}
import hognose.protocol.message.{Messages, Request, Response, ResultBody}

import scala.concurrent.duration.*

/** Compression in [[FrameTransport]], byte for byte on a raw socket: v4 bodies are `[int]` length
  * plus an LZ4 block with the Compression flag (spec v4 §5), v5 segments use the 8-byte compressed
  * header (spec v5 §2). Do not edit to make an implementation pass.
  */
class CompressionGoldenSuite extends munit.CatsEffectSuite:

  private val timeout = 5.seconds

  private def bytes(hex: String): ByteVector =
    ByteVector.fromValidHex(hex.filterNot(_.isWhitespace))

  private def attempt[A](result: Attempt[A]): IO[A] =
    result.fold(err => IO.raiseError(ProtocolException(err)), IO.pure)

  private def boundAddress(address: GenSocketAddress): IO[SocketAddress[Host]] =
    address match
      case sa: SocketAddress[Host @unchecked] => IO.pure(sa)
      case other => IO.raiseError(new IllegalStateException(s"not bound to an IP: $other"))

  /** Runs `server` on the accepted socket and `client` on a transport connected to it. */
  private def wire[A, B](server: Socket[IO] => IO[A])(client: FrameTransport[IO] => IO[B]) =
    Network[IO].bind(SocketAddress(ip"127.0.0.1", Port.Wildcard)).use { serverSocket =>
      val serverSide = serverSocket.accept.take(1).evalMap(server).compile.onlyOrError
      val clientSide = boundAddress(serverSocket.address).flatMap { address =>
        Network[IO].connect(address).use(socket => FrameTransport(socket).flatMap(client))
      }
      (serverSide, clientSide).parTupled.timeout(timeout)
    }

  /** A QUERY envelope whose body is 32 distinct bytes: no 4-byte sequence repeats, so LZ4 can only
    * emit literals.
    */
  private val distinct: Envelope =
    Envelope(
      V4,
      Direction.Request,
      Flags.empty,
      1,
      Opcode.Query,
      ByteVector((0 until 32).map(_.toByte))
    )

  test("v4: a QUERY body becomes [int] 32 + one literals-only block, flag 0x01") {
    val expected = bytes(
      "04 01 0001 07 00000026" + // header: Compression flag, body of 4 + 2 + 32 bytes
        "00000020" +             // uncompressed length
        "f0 11" +                // 15 + 17 literals, no match
        (0 until 32).map(i => f"$i%02x").mkString
    )
    wire(socket => socket.readN(expected.size.toInt).map(_.toByteVector)) { transport =>
      transport.enableCompression(Compression.lz4) *> transport.write(Chunk.singleton(distinct))
    }.map { case (written, _) => assertEquals(written, expected) }
  }

  test("v4: STARTUP and OPTIONS stay uncompressed with compression on") {
    val startup = Request.Startup(Map("CQL_VERSION" -> "3.0.0", "COMPRESSION" -> "lz4"))
    for
      envelopes <- List(
        Messages.requestEnvelope(V4, 0, Request.Options),
        Messages.requestEnvelope(V4, 1, startup)
      ).traverse(attempt)
      plain <- envelopes.traverse(e => attempt(Envelope.codec().encode(e)).map(_.bytes))
      expected = plain.reduce(_ ++ _)
      result <- wire(socket => socket.readN(expected.size.toInt).map(_.toByteVector)) { transport =>
        transport.enableCompression(Compression.lz4) *> transport.write(Chunk.from(envelopes))
      }
    yield assertEquals(result._1, expected)
  }

  test("v4: a compressed RESULT is read decompressed, with the flag cleared") {
    // RESULT Void: body 00000001, compressed as [int] 4 + token 0x40 + 4 literals
    val wireBytes = bytes("84 01 0001 08 00000009  00000004 40 00000001")
    wire(socket => socket.write(Chunk.byteVector(wireBytes))) { transport =>
      transport.enableCompression(Compression.lz4) *>
        transport.incoming.take(1).compile.onlyOrError
    }.flatMap { case (_, envelope) =>
      IO(assertEquals(envelope.flags, Flags.empty)) *>
        IO(assertEquals(envelope.body, bytes("00000001"))) *>
        attempt(Messages.decodeResponseEnvelope(envelope)).map { body =>
          assertEquals(body.message, Response.Result(ResultBody.Void))
        }
    }
  }

  test("v4: a compressed frame without negotiated compression fails the stream") {
    val wireBytes = bytes("84 01 0001 08 00000009  00000004 40 00000001")
    wire(socket => socket.write(Chunk.byteVector(wireBytes))) { transport =>
      transport.incoming.take(1).compile.onlyOrError.attempt
    }.map { case (_, result) =>
      assert(result.left.exists(_.isInstanceOf[ProtocolException]), s"got $result")
    }
  }

  test("v5: after READY, segments carry the 8-byte compressed header") {
    val readyBytes = bytes("850000000200000000")
    // a QUERY that compresses well, and OPTIONS, which does not
    val big =
      Envelope(V5, Direction.Request, Flags.empty, 2, Opcode.Query, ByteVector.fill(4000)(0x61))
    val options = Envelope(V5, Direction.Request, Flags.empty, 1, Opcode.Options, ByteVector.empty)
    val codec   = Segment.codec(Some(Lz4.segmentCompressor))
    for
      payload <- attempt(Envelope.codec().encode(options)).map(_.bytes)
      large   <- attempt(Envelope.codec().encode(big)).map(_.bytes)
      result  <- wire { socket =>
        for
          _     <- socket.write(Chunk.byteVector(readyBytes))
          first <- socket.readN(8 + payload.size.toInt + 4)
          rest  <- socket.reads.take(8 + 4 + 64).compile.to(ByteVector)
        yield (first.toByteVector, rest)
      } { transport =>
        transport.enableCompression(Compression.lz4) *>
          transport.incoming.take(1).compile.drain *>
          transport.write(Chunk.singleton(options)) *>
          transport.write(Chunk.singleton(big))
      }
      (small, compressed) = result._1
      decodedSmall <- attempt(codec.decode(small.bits))
      // too small to shrink: sent as is, uncompressed length 0
      _ = assertEquals(decodedSmall.value, Segment(payload, selfContained = true))
      _ = assert(decodedSmall.remainder.isEmpty)
      _ = assertEquals(small.drop(8).take(payload.size), payload)
      decodedLarge <- attempt(codec.decode(compressed.bits))
    yield
      assertEquals(decodedLarge.value, Segment(large, selfContained = true))
      assert(compressed.size < 8 + 4 + 64, s"4009 bytes of envelope took ${compressed.size}")
  }
