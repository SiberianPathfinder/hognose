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

import cats.effect.{IO, Resource}
import cats.effect.unsafe.implicits.global
import cats.syntax.all.*
import com.comcast.ip4s.{Host, SocketAddress}
import hognose.core.{Compression, ConnectionConfig}
import hognose.cql.*
import hognose.cql.cluster.ClusterConfig
import hognose.cql.codec.all.*

import scala.concurrent.duration.*

/** [[Workload]] on a hognose `Session.cluster` with one connection per node, every node address
  * translated to `contact`, the request timeout raised to 30 seconds (the concurrent benchmarks
  * queue many requests behind a single node), and the protocol version and compression of
  * `settings`. Each call runs its `IO` with the global runtime and waits for it, as code outside
  * `IO` would; the concurrent calls run their requests with `parTraverse` in a single `IO`, and
  * [[Workload.scan]] folds over `PreparedQuery.stream`.
  */
object HognoseWorkload:

  def apply(contact: SocketAddress[Host], settings: Settings): Resource[IO, Workload] =
    Session
      .cluster[IO](
        List(contact),
        SessionConfig[IO](
          connection = ConnectionConfig[IO](
            protocolVersion = Some(settings.protocol),
            compression = Option.when(settings.lz4)(Compression.lz4),
            requestTimeout = 30.seconds
          ),
          keyspace = Some(Schema.Keyspace)
        ),
        ClusterConfig(addressTranslator = _ => contact)
      )
      .evalMap { session =>
        (
          session.prepare(cql"SELECT v FROM kv WHERE id = $int".query(text)),
          session.prepare(cql"INSERT INTO kv (id, v) VALUES ($int, $text)".command),
          session.prepare(
            cql"SELECT c, name, amount, score, id, at FROM wide WHERE p = $int".query(
              (int *: text *: bigint *: double *: uuid *: timestamp).to[Schema.WideRow]
            )
          )
        ).tupled.map { (kvRead, kvWrite, wideScan) =>
          new Workload:
            def readOne(id: Int): String = kvRead.unique(id).unsafeRunSync()

            def writeOne(id: Int, value: String): Unit =
              kvWrite.execute((id, value)).void.unsafeRunSync()

            def readMany(ids: Array[Int]): Long =
              ids.toList
                .parTraverse(id => kvRead.option(id))
                .map(_.flatten.map(_.length.toLong).sum)
                .unsafeRunSync()

            def writeMany(ids: Array[Int], value: Int => String): Unit =
              ids.toList.parTraverse_(id => kvWrite.execute((id, value(id)))).unsafeRunSync()

            def scan(p: Int): Long =
              wideScan.stream(p).compile.fold(0L)((sum, row) => sum + row.checksum).unsafeRunSync()
        }
      }
