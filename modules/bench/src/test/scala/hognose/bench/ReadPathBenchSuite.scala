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

import cats.effect.IO
import cats.syntax.all.*
import munit.CatsEffectSuite
import hognose.core.net.FrameTransport
import hognose.protocol.ProtocolVersion
import hognose.protocol.frame.Opcode
import hognose.protocol.message.{Response, ResultBody}

import java.util.concurrent.Executors
import scala.concurrent.ExecutionContext

/** [[ReadPathBench]] measures what it says: the bytes it reads are READY and then the responses,
  * and every exchange gets the RESULT Rows a node would send.
  */
class ReadPathBenchSuite extends CatsEffectSuite:

  test("the served bytes are READY, then the responses in segments read in pieces") {
    for
      bytes     <- ReadPathBench.served(DriverBench.Concurrency)
      socket    <- MemorySocket.preloaded(bytes)
      transport <- FrameTransport[IO](socket)
      read      <- transport.incoming.compile.toList
      framed    <- transport.isFramed
    yield
      assert(bytes.size > MemorySocket.ReadSize, s"only ${bytes.size} bytes")
      assertEquals(read.map(_.opcode).distinct, List(Opcode.Ready, Opcode.Result))
      assertEquals(read.map(_.stream.toInt), (0 to DriverBench.Concurrency).toList)
      assert(framed)
  }

  test("concurrent exchanges each get one row of one 100-character cell") {
    val executor = Executors.newSingleThreadExecutor()
    ReadPathBench
      .connected(ExecutionContext.fromExecutor(executor))
      .use { mux =>
        List
          .fill(DriverBench.Concurrency)(ReadPathBench.request)
          .parTraverse(mux.exchange(_, ProtocolVersion.V5))
      }
      .map { replies =>
        assertEquals(replies.size, DriverBench.Concurrency)
        replies.foreach { reply =>
          reply.message match
            case Response.Result(ResultBody.Rows(_, Vector(Vector(Some(cell))))) =>
              assertEquals(cell.size, 100L)
            case other => fail(s"unexpected $other")
        }
      }
      .guarantee(IO(executor.shutdownNow()).void)
  }

  test("concurrent session reads each decode the row to its 100-character value") {
    val executor = Executors.newSingleThreadExecutor()
    ReadPathBench
      .connected(ExecutionContext.fromExecutor(executor))
      .flatMap(ReadPathBench.prepared)
      .use(read => List.range(0, DriverBench.Concurrency).parTraverse(read.option))
      .map { values =>
        assertEquals(values.size, DriverBench.Concurrency)
        values.foreach(value => assertEquals(value, Some("v" * 100)))
      }
      .guarantee(IO(executor.shutdownNow()).void)
  }
