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
import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.config.{DefaultDriverOption, DriverConfigLoader}
import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, BoundStatement, PreparedStatement, Row}
import hognose.protocol.ProtocolVersion

import java.net.InetSocketAddress
import java.util.concurrent.CompletableFuture
import scala.annotation.tailrec

/** [[Workload]] on a DataStax java-driver `CqlSession` (Apache Cassandra java-driver 4.x) with its
  * defaults, one connection per node among them, except: the contact point `contact` in the local
  * data center `datacenter1`, the request timeout raised to 30 seconds as for hognose, and the
  * protocol version (`advanced.protocol.version`) and compression (`advanced.protocol.compression`)
  * of `settings`, set through a programmatic config loader. The single calls use the synchronous
  * `execute`; the concurrent calls start every request with `executeAsync` and then wait for all of
  * them, or, with `io`, all four run as an application on cats-effect would run them: every request
  * an `IO.fromCompletionStage`, the concurrent ones with `parTraverse`, as in [[HognoseWorkload]].
  * [[Workload.scan]] iterates the `ResultSet`, which fetches the pages in turn, reading every
  * column of each row.
  */
object DataStaxWorkload:

  def apply(
      contact: SocketAddress[Host],
      settings: Settings,
      io: Boolean = false
  ): Resource[IO, Workload] =
    val version = settings.protocol match
      case ProtocolVersion.V4 => "V4"
      case ProtocolVersion.V5 => "V5"
    val compression = if settings.lz4 then "lz4" else "none"
    Resource
      .make(
        IO.blocking(
          CqlSession
            .builder()
            .addContactPoint(new InetSocketAddress(contact.host.toString, contact.port.value))
            .withLocalDatacenter("datacenter1")
            .withKeyspace(Schema.Keyspace)
            .withConfigLoader(
              DriverConfigLoader
                .programmaticBuilder()
                .withString(DefaultDriverOption.PROTOCOL_VERSION, version)
                .withString(DefaultDriverOption.PROTOCOL_COMPRESSION, compression)
                .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, java.time.Duration.ofSeconds(30))
                .build()
            )
            .build()
        )
      )(session => IO.blocking(session.close()))
      .evalMap { session =>
        for
          kvRead    <- IO.blocking(session.prepare("SELECT v FROM kv WHERE id = ?"))
          kvWrite   <- IO.blocking(session.prepare("INSERT INTO kv (id, v) VALUES (?, ?)"))
          wideQuery <- IO.blocking(
            session.prepare("SELECT c, name, amount, score, id, at FROM wide WHERE p = ?")
          )
        yield
          val direct = workload(session, kvRead, kvWrite, wideQuery)
          if io then inIO(session, kvRead, kvWrite, direct) else direct
      }

  /** The [[Workload]] over `session` and its prepared statements. */
  private def workload(
      session: CqlSession,
      kvRead: PreparedStatement,
      kvWrite: PreparedStatement,
      wideQuery: PreparedStatement
  ): Workload =
    new Workload:
      def readOne(id: Int): String =
        val row = Option(session.execute(kvRead.bind(Integer.valueOf(id))).one()).getOrElse(
          throw new NoSuchElementException(s"no row $id in kv")
        )
        row.getString(0)

      def writeOne(id: Int, value: String): Unit =
        val _ = session.execute(kvWrite.bind(Integer.valueOf(id), value))

      def readMany(ids: Array[Int]): Long =
        val futures: Array[CompletableFuture[AsyncResultSet]] =
          ids.map(id => session.executeAsync(kvRead.bind(Integer.valueOf(id))).toCompletableFuture)
        futures.foldLeft(0L) { (sum, future) =>
          Option(future.join().one()).fold(sum)(row => sum + row.getString(0).length)
        }

      def writeMany(ids: Array[Int], value: Int => String): Unit =
        val futures: Array[CompletableFuture[AsyncResultSet]] =
          ids.map(id =>
            session.executeAsync(kvWrite.bind(Integer.valueOf(id), value(id))).toCompletableFuture
          )
        futures.foreach(_.join())

      def scan(p: Int): Long =
        sumChecksums(session.execute(wideQuery.bind(Integer.valueOf(p))).iterator(), 0L)

  /** The reads and writes of `kv` in `IO`; the scan is that of `direct`. */
  private def inIO(
      session: CqlSession,
      kvRead: PreparedStatement,
      kvWrite: PreparedStatement,
      direct: Workload
  ): Workload =
    def run(statement: => BoundStatement): IO[AsyncResultSet] =
      IO.fromCompletionStage(IO(session.executeAsync(statement)))
    def read(id: Int): IO[Option[String]] =
      run(kvRead.bind(Integer.valueOf(id))).map(rows => Option(rows.one()).map(_.getString(0)))
    def write(id: Int, value: String): IO[Unit] =
      run(kvWrite.bind(Integer.valueOf(id), value)).void

    new Workload:
      def readOne(id: Int): String =
        read(id)
          .flatMap(IO.fromOption(_)(new NoSuchElementException(s"no row $id in kv")))
          .unsafeRunSync()

      def writeOne(id: Int, value: String): Unit = write(id, value).unsafeRunSync()

      def readMany(ids: Array[Int]): Long =
        ids.toList.parTraverse(read).map(_.flatten.map(_.length.toLong).sum).unsafeRunSync()

      def writeMany(ids: Array[Int], value: Int => String): Unit =
        ids.toList.parTraverse_(id => write(id, value(id))).unsafeRunSync()

      def scan(p: Int): Long = direct.scan(p)

  /** The sum of the [[Schema.checksum]] of the rows of `rows`, reading every column of each. */
  @tailrec
  private def sumChecksums(rows: java.util.Iterator[Row], sum: Long): Long =
    if rows.hasNext then
      val row      = rows.next()
      val checksum = Schema.checksum(
        row.getInt(0),
        row.getString(1),
        row.getLong(2),
        row.getDouble(3),
        row.getUuid(4),
        row.getInstant(5)
      )
      sumChecksums(rows, sum + checksum)
    else sum
