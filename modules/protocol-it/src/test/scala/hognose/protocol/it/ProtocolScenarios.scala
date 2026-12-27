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

package hognose.protocol.it

import cats.effect.IO
import cats.syntax.all.*
import com.comcast.ip4s.*
import munit.Location
import scodec.Codec
import scodec.bits.ByteVector
import hognose.protocol.{Consistency, ProtocolVersion, Value}
import hognose.protocol.frame.Envelope
import hognose.protocol.message.*
import hognose.protocol.types.{CqlCodecs, CqlDuration, DataType}

import java.time.{Instant, LocalDate, LocalTime}
import java.util.UUID

/** End-to-end protocol scenarios, run against one Cassandra version over every protocol version.
  *
  * Each scenario registers one test per protocol version in [[ProtocolScenarios.Protocols]], named
  * `[<version> v<n>] ...`. Scenarios that only make sense in one protocol say so. Every test opens
  * its own connection and creates its own keyspace (SimpleStrategy, RF 1), named after the protocol
  * too, so the tests do not depend on each other.
  *
  * @param image
  *   the Docker image, e.g. `cassandra:4.1`.
  * @param version
  *   the Cassandra version, e.g. `4.1`. Fixture folders are named after it.
  */
abstract class ProtocolScenarios(image: String, version: String)
    extends CassandraSuite(image, version):

  /** Rows of a Rows result: metadata and undecoded cells. */
  private type Rows = (RowsMetadata, Vector[Vector[Option[ByteVector]]])

  /** Upper bound on pages in the paging scenario, so a misbehaving server cannot loop forever. */
  private val MaxPages = 10

  /** Every scenario runs over both protocol versions unless it says otherwise. */
  private val Protocols: List[ProtocolVersion] = List(ProtocolVersion.V4, ProtocolVersion.V5)

  /** Scenarios about segments, metadata ids and per-request keyspaces only exist in v5. */
  private val V5Only: List[ProtocolVersion] = List(ProtocolVersion.V5)

  /** Vector types exist from Cassandra 5.0 on. */
  private val hasVectors: Boolean = version.startsWith("5.")

  /** Registers one test per protocol in `protocols`, named `[<version> <protocol>] name`. */
  private def scenario(name: String, protocols: List[ProtocolVersion] = Protocols)(
      body: ProtocolVersion => IO[Unit]
  )(using Location): Unit =
    protocols.foreach(protocol => test(s"[$version ${label(protocol)}] $name")(body(protocol)))

  scenario("OPTIONS lists the protocol and STARTUP answers READY") { protocol =>
    // In v5 the OPTIONS goes out as a v4 envelope: that is how a client learns that v5 exists.
    val optionsVersion = Option.when(protocol == ProtocolVersion.V5)(ProtocolVersion.V4)
    val listed         = s"${protocol.number}/"
    rawConnection(protocol).use { connection =>
      for
        options <- connection.exchange(Request.Options, envelopeVersion = optionsVersion)
        _       <- IO.whenA(protocol == ProtocolVersion.V4)(save(protocol, "supported", options._1))
        _       <- IO {
          options._2.message match
            case Response.Supported(supported) =>
              assert(
                supported.getOrElse("PROTOCOL_VERSIONS", Nil).exists(_.startsWith(listed)),
                s"PROTOCOL_VERSIONS: ${supported.get("PROTOCOL_VERSIONS")}"
              )
            case other => fail(s"OPTIONS answered with $other")
        }
        ready <- connection.exchange(Request.Startup(Request.DefaultStartupOptions))
        _     <- save(protocol, "ready", ready._1)
      yield assertEquals(ready._2.message, Response.Ready)
    }
  }

  scenario("SELECT * FROM system.local returns rows with release_version") { protocol =>
    connection(protocol).use { c =>
      for
        exchange <- c.exchange(query("SELECT * FROM system.local"))
        _        <- save(protocol, "rows-system-local", exchange._1)
        rows     <- rowsOf(exchange._2.message)
        columns  <- metadataColumns(rows._1)
        names = columns.map(_.name)
        _ <- IO(assert(names.contains("key"), s"columns: $names"))
        index = names.indexOf("release_version")
        release <- IO.fromOption(rows._2.headOption.flatMap(cellAt(_, index)))(
          new AssertionError("system.local has no release_version cell")
        )
        text <- decode(CqlCodecs.text, release)
        _    <- IO(assert(text.startsWith(version), s"release_version $text vs $version"))
      yield ()
    }
  }

  scenario("CREATE KEYSPACE reports a schema change and USE sets the keyspace") { protocol =>
    val ks = ksName("ks_ddl", protocol)
    connection(protocol).use { c =>
      for
        created <- c.exchange(query(createKeyspaceCql(ks)))
        _       <- save(protocol, "schema-change-keyspace", created._1)
        _       <- IO(
          assertEquals(
            created._2.message,
            Response.Result(
              ResultBody.SchemaChanged(
                SchemaChange(ChangeType.Created, SchemaTarget.Keyspace(ks))
              )
            )
          )
        )
        used <- c.exchange(query(s"USE $ks"))
        _    <- save(protocol, "set-keyspace", used._1)
        _    <- IO(assertEquals(used._2.message, Response.Result(ResultBody.SetKeyspace(ks))))
      yield ()
    }
  }

  scenario("every type round-trips through PREPARE, EXECUTE and SELECT") { protocol =>
    connection(protocol).use { c =>
      val ks      = ksName("ks_types", protocol)
      val columns = allTypeColumns(ks)
      val specs   = columns.map(col => ColumnSpec(ks, "all_types", col.name, col.dataType))
      val insert  =
        s"INSERT INTO $ks.all_types (${columns.map(_.name).mkString(", ")}) " +
          s"VALUES (${columns.map(_ => "?").mkString(", ")})"
      for
        _ <- createKeyspace(c, ks)
        _ <- run(c, s"CREATE TYPE $ks.point (x int, label text)")
        _ <- run(
          c,
          s"""CREATE TABLE $ks.all_types (
             |  pk int PRIMARY KEY,
             |  c_ascii ascii, c_bigint bigint, c_blob blob, c_boolean boolean,
             |  c_date date, c_decimal decimal, c_double double, c_duration duration,
             |  c_float float, c_inet inet, c_int int, c_smallint smallint, c_text text,
             |  c_time time, c_timestamp timestamp, c_timeuuid timeuuid, c_tinyint tinyint,
             |  c_uuid uuid, c_varchar varchar, c_varint varint,
             |  c_list list<int>, c_set set<text>, c_map map<text, int>,
             |  c_tuple tuple<int, text>, c_udt frozen<point>,
             |  c_nested list<frozen<list<int>>>
             |)""".stripMargin
        )
        prepared <- c.exchange(Request.Prepare(insert))
        _        <- save(protocol, "prepared-insert", prepared._1)
        prep     <- preparedOf(prepared._2.message)
        _        <- IO(assertEquals(prep.metadata, PreparedMetadata(List(0), specs)))
        values   <- columns.traverse(_.input)
        executed <- c.ask(
          Request.Execute(
            prep.id,
            prep.resultMetadataId,
            QueryParameters(Consistency.One, QueryValues.Positional(values))
          )
        )
        _        <- resultOf(executed).map(assertEquals(_, ResultBody.Void))
        selected <- c.exchange(query(s"SELECT * FROM $ks.all_types WHERE pk = 1"))
        _        <- save(protocol, "rows-all-types", selected._1)
        rows     <- rowsOf(selected._2.message)
        // SELECT * returns regular columns in name order, not in table order, so the specs are
        // compared as sets and every cell is matched to its column by name.
        ordered <- metadataColumns(rows._1)
        _       <- IO(assertEquals(ordered.sortBy(_.name), specs.sortBy(_.name)))
        row     <- singleRow(rows._2)
        _       <- checkRow(orderLike(columns, ordered), row)
      yield ()
    }
  }

  scenario("counter columns increment and read back as counter") { protocol =>
    connection(protocol).use { c =>
      val ks = ksName("ks_counter", protocol)
      for
        _        <- createKeyspace(c, ks)
        _        <- run(c, s"CREATE TABLE $ks.hits (id int PRIMARY KEY, c counter)")
        _        <- run(c, s"UPDATE $ks.hits SET c = c + 1 WHERE id = 1")
        _        <- run(c, s"UPDATE $ks.hits SET c = c + 1 WHERE id = 1")
        selected <- c.ask(query(s"SELECT c FROM $ks.hits WHERE id = 1")).flatMap(rowsOf)
        columns  <- metadataColumns(selected._1)
        _        <- IO(assertEquals(columns.map(_.dataType), List(DataType.Counter)))
        row      <- singleRow(selected._2)
        value    <- readCell(cellAt(row, 0), CqlCodecs.counter)
        _        <- IO(assertEquals(value, Some(2L)))
      yield ()
    }
  }

  scenario("paging follows paging_state until no more pages") { protocol =>
    connection(protocol).use { c =>
      val ks  = ksName("ks_paging", protocol)
      val cql = s"SELECT * FROM $ks.items WHERE pk = 1"
      for
        _ <- createKeyspace(c, ks)
        _ <- run(c, s"CREATE TABLE $ks.items (pk int, ck int, v text, PRIMARY KEY (pk, ck))")
        _ <- (1 to 5).toList.traverse_(i =>
          run(c, s"INSERT INTO $ks.items (pk, ck, v) VALUES (1, $i, 'v$i')")
        )
        first <- c.exchange(
          Request.Query(cql, QueryParameters(Consistency.One, pageSize = Some(2)))
        )
        _         <- save(protocol, "rows-paged", first._1)
        firstRows <- rowsOf(first._2.message)
        _     <- IO(assert(firstRows._1.pagingState.isDefined, "first page has no paging state"))
        pages <- followPages(c, cql, 2, firstRows._1.pagingState, Vector(firstRows))
        _     <- IO(assertEquals(pages.map(_._2.size), Vector(2, 2, 1)))
        _     <- IO(assertEquals(pages.last._1.pagingState, None))
        keys  <- pages.flatMap(_._2).traverse(row => readCell(cellAt(row, 1), CqlCodecs.int))
        _     <- IO(assertEquals(keys, (1 to 5).toVector.map(Some(_))))
      yield ()
    }
  }

  scenario("skip_metadata drops column specs, cells still decode") { protocol =>
    connection(protocol).use { c =>
      val ks = ksName("ks_nometa", protocol)
      for
        _        <- createKeyspace(c, ks)
        _        <- run(c, s"CREATE TABLE $ks.people (pk int PRIMARY KEY, name text, n bigint)")
        _        <- run(c, s"INSERT INTO $ks.people (pk, name, n) VALUES (1, 'ada', 1815)")
        prepared <- c
          .ask(Request.Prepare(s"SELECT pk, name, n FROM $ks.people WHERE pk = ?"))
          .flatMap(preparedOf)
        key      <- encode(CqlCodecs.int, 1).map(Value.Present(_))
        executed <- c.exchange(executeKey(prepared.id, prepared.resultMetadataId, key))
        _        <- save(protocol, "rows-no-metadata", executed._1)
        rows     <- rowsOf(executed._2.message)
        _        <- IO(assertEquals(rows._1.columns, None))
        _        <- IO(assertEquals(rows._1.columnCount, 3))
        row      <- singleRow(rows._2)
        pk       <- readCell(cellAt(row, 0), CqlCodecs.int)
        name     <- readCell(cellAt(row, 1), CqlCodecs.text)
        n        <- readCell(cellAt(row, 2), CqlCodecs.bigint)
        _        <- IO(assertEquals((pk, name, n), (Some(1), Some("ada"), Some(1815L))))
      yield ()
    }
  }

  scenario("logged, unlogged and counter batches apply their statements") { protocol =>
    connection(protocol).use { c =>
      val ks = ksName("ks_batch", protocol)
      for
        _        <- createKeyspace(c, ks)
        _        <- run(c, s"CREATE TABLE $ks.items (pk int PRIMARY KEY, v text)")
        _        <- run(c, s"CREATE TABLE $ks.hits (id int PRIMARY KEY, c counter)")
        prepared <- c
          .ask(Request.Prepare(s"INSERT INTO $ks.items (pk, v) VALUES (?, ?)"))
          .flatMap(preparedOf)
        bound <- (encode(CqlCodecs.int, 2), encode(CqlCodecs.text, "b")).tupled.map {
          case (pk, v) => List(Value.Present(pk), Value.Present(v))
        }
        logged <- c.exchange(
          Request.Batch(
            BatchType.Logged,
            List(
              BatchQuery(
                BatchStatement.Text(s"INSERT INTO $ks.items (pk, v) VALUES (1, 'a')"),
                Nil
              ),
              BatchQuery(BatchStatement.Prepared(prepared.id), bound)
            ),
            Consistency.One
          )
        )
        _        <- save(protocol, "void", logged._1)
        _        <- resultOf(logged._2.message).map(assertEquals(_, ResultBody.Void))
        unlogged <- c.send(
          Request.Batch(
            BatchType.Unlogged,
            List(
              BatchQuery(
                BatchStatement.Text(s"INSERT INTO $ks.items (pk, v) VALUES (3, 'c')"),
                Nil
              ),
              BatchQuery(
                BatchStatement.Text(s"INSERT INTO $ks.items (pk, v) VALUES (4, 'd')"),
                Nil
              )
            ),
            Consistency.One
          )
        )
        _       <- resultOf(unlogged.message).map(assertEquals(_, ResultBody.Void))
        counter <- c.send(
          Request.Batch(
            BatchType.Counter,
            List.fill(2)(
              BatchQuery(
                BatchStatement.Text(s"UPDATE $ks.hits SET c = c + 1 WHERE id = 9"),
                Nil
              )
            ),
            Consistency.One
          )
        )
        _     <- resultOf(counter.message).map(assertEquals(_, ResultBody.Void))
        items <- c.ask(query(s"SELECT pk, v FROM $ks.items")).flatMap(rowsOf)
        pairs <- items._2.traverse { row =>
          (readCell(cellAt(row, 0), CqlCodecs.int), readCell(cellAt(row, 1), CqlCodecs.text)).tupled
        }
        _ <- IO(
          assertEquals(
            pairs.toSet,
            Set(
              (Some(1), Some("a")),
              (Some(2), Some("b")),
              (Some(3), Some("c")),
              (Some(4), Some("d"))
            )
          )
        )
        hits  <- c.ask(query(s"SELECT c FROM $ks.hits WHERE id = 9")).flatMap(rowsOf)
        hit   <- singleRow(hits._2)
        count <- readCell(cellAt(hit, 0), CqlCodecs.counter)
        _     <- IO(assertEquals(count, Some(2L)))
      yield ()
    }
  }

  scenario("tracing id and warnings arrive in one response") { protocol =>
    connection(protocol).use { c =>
      val ks = ksName("ks_trace", protocol)
      for
        _        <- createKeyspace(c, ks)
        _        <- run(c, s"CREATE TABLE $ks.t (pk int PRIMARY KEY, v int)")
        _        <- run(c, s"INSERT INTO $ks.t (pk, v) VALUES (1, 1)")
        exchange <- c.exchange(query(s"SELECT count(*) FROM $ks.t"), tracing = true)
        _        <- save(protocol, "rows-tracing-warning", exchange._1)
        _        <- IO(assert(exchange._2.tracingId.isDefined, "no tracing id"))
        _        <- IO(assert(exchange._2.warnings.nonEmpty, "no warnings"))
        rows     <- rowsOf(exchange._2.message)
        row      <- singleRow(rows._2)
        count    <- readCell(cellAt(row, 0), CqlCodecs.bigint)
        _        <- IO(assertEquals(count, Some(1L)))
      yield ()
    }
  }

  scenario("server errors come back as typed ERROR bodies") { protocol =>
    connection(protocol).use { c =>
      val ks = ksName("ks_errors", protocol)
      // The metadata id sent with an unknown statement id: v5 requires one, v4 has none.
      val unknownId       = ByteVector.fill(16L)(0x5a)
      val unknownMetadata = Option.when(protocol == ProtocolVersion.V5)(ByteVector.fill(16L)(0x3c))
      for
        _           <- createKeyspace(c, ks)
        _           <- run(c, s"CREATE TABLE $ks.t (pk int PRIMARY KEY, v text)")
        syntax      <- c.exchange(query("SELEC * FROM system.local"))
        _           <- save(protocol, "error-syntax", syntax._1)
        syntaxError <- errorOf(syntax._2.message)
        _           <- IO(assertEquals(syntaxError.kind, ErrorKind.SyntaxError))
        missing     <- c.ask(query(s"SELECT * FROM $ks.missing")).flatMap(errorOf)
        _           <- IO(assertEquals(missing.kind, ErrorKind.Invalid))
        unprepared  <- c.exchange(
          Request.Execute(unknownId, unknownMetadata, QueryParameters(Consistency.One))
        )
        _             <- save(protocol, "error-unprepared", unprepared._1)
        unpreparedErr <- errorOf(unprepared._2.message)
        _             <- IO(assertEquals(unpreparedErr.kind, ErrorKind.Unprepared(unknownId)))
        tableAgain    <- c.exchange(query(s"CREATE TABLE $ks.t (pk int PRIMARY KEY, v text)"))
        _             <- save(protocol, "error-already-exists", tableAgain._1)
        tableErr      <- errorOf(tableAgain._2.message)
        _             <- IO(assertEquals(tableErr.kind, ErrorKind.AlreadyExists(ks, "t")))
        ksAgain       <- c.ask(query(createKeyspaceCql(ks))).flatMap(errorOf)
        _             <- IO(assertEquals(ksAgain.kind, ErrorKind.AlreadyExists(ks, "")))
        unavailable   <- c.exchange(
          Request.Query(s"SELECT * FROM $ks.t WHERE pk = 1", QueryParameters(Consistency.Two))
        )
        _              <- save(protocol, "error-unavailable", unavailable._1)
        unavailableErr <- errorOf(unavailable._2.message)
        _              <- IO(
          assertEquals(unavailableErr.kind, ErrorKind.Unavailable(Consistency.Two, 2, 1))
        )
      yield ()
    }
  }

  scenario("REGISTER SCHEMA_CHANGE delivers a table creation as an EVENT") { protocol =>
    (connection(protocol), connection(protocol)).tupled.use { case (a, b) =>
      val ks = ksName("ks_events", protocol)
      for
        _          <- createKeyspace(b, ks)
        registered <- a.ask(Request.Register(List(EventType.SchemaChange)))
        _          <- IO(assertEquals(registered, Response.Ready))
        _          <- run(b, s"CREATE TABLE $ks.t (pk int PRIMARY KEY)")
        event      <- a.nextEvent()
        _          <- save(protocol, "event-schema-change", event._1)
        _          <- IO(assertEquals(event._1.stream, (-1).toShort))
        _          <- IO(
          assertEquals(
            event._2,
            EventBody.SchemaChanged(SchemaChange(ChangeType.Created, SchemaTarget.Table(ks, "t")))
          )
        )
      yield ()
    }
  }

  scenario("v5 large response: a SELECT over 128 KiB arrives in fragments and decodes", V5Only) {
    protocol =>
      connection(protocol).use { c =>
        val ks   = ksName("ks_bigresp", protocol)
        val rows = (0 until 40).toVector
        for
          _ <- createKeyspace(c, ks)
          _ <- run(c, s"CREATE TABLE $ks.big (pk int, ck int, body text, PRIMARY KEY (pk, ck))")
          _ <- rows.traverse_(i =>
            run(c, s"INSERT INTO $ks.big (pk, ck, body) VALUES (1, $i, '${bodyOf(i)}')")
          )
          before   <- c.fragmentsReceived
          exchange <- c.exchange(query(s"SELECT * FROM $ks.big WHERE pk = 1"))
          after    <- c.fragmentsReceived
          _ <- IO(assert(after > before, s"no fragments arrived: $before before, $after after"))
          result <- rowsOf(exchange._2.message)
          names  <- metadataColumns(result._1).map(_.map(_.name))
          ckIndex   = names.indexOf("ck")
          bodyIndex = names.indexOf("body")
          decoded <- result._2.traverse { row =>
            (
              readCell(cellAt(row, ckIndex), CqlCodecs.int),
              readCell(cellAt(row, bodyIndex), CqlCodecs.text)
            ).tupled
          }
          _ <- IO(assertEquals(decoded, rows.map(i => (Some(i), Some(bodyOf(i))))))
        yield ()
      }
  }

  scenario("v5 large request: a 200 KiB bind value is fragmented and reads back", V5Only) {
    protocol =>
      connection(protocol).use { c =>
        val ks      = ksName("ks_bigreq", protocol)
        val payload = ByteVector((0 until 200 * 1024).map(i => (i % 251).toByte).toArray)
        for
          _        <- createKeyspace(c, ks)
          _        <- run(c, s"CREATE TABLE $ks.blobs (pk int PRIMARY KEY, data blob)")
          prepared <- c
            .ask(Request.Prepare(s"INSERT INTO $ks.blobs (pk, data) VALUES (?, ?)"))
            .flatMap(preparedOf)
          key      <- encode(CqlCodecs.int, 1)
          data     <- encode(CqlCodecs.blob, payload)
          executed <- c.ask(
            Request.Execute(
              prepared.id,
              prepared.resultMetadataId,
              QueryParameters(
                Consistency.One,
                QueryValues.Positional(List(Value.Present(key), Value.Present(data)))
              )
            )
          )
          _        <- resultOf(executed).map(assertEquals(_, ResultBody.Void))
          selected <- c.ask(query(s"SELECT data FROM $ks.blobs WHERE pk = 1")).flatMap(rowsOf)
          row      <- singleRow(selected._2)
          read     <- readCell(cellAt(row, 0), CqlCodecs.blob)
          _        <- IO(assertEquals(read.map(_.size), Some(payload.size)))
          _        <- IO(assertEquals(read, Some(payload)))
        yield ()
      }
  }

  scenario(
    "v5 Metadata_changed: a stale result metadata id gets the new metadata, then the new id works",
    V5Only
  ) { protocol =>
    connection(protocol).use { c =>
      val ks  = ksName("ks_meta", protocol)
      val cql = s"SELECT * FROM $ks.t WHERE pk = ?"
      for
        _        <- createKeyspace(c, ks)
        _        <- run(c, s"CREATE TABLE $ks.t (pk int PRIMARY KEY, v text)")
        _        <- run(c, s"INSERT INTO $ks.t (pk, v) VALUES (1, 'one')")
        prepared <- c.ask(Request.Prepare(cql)).flatMap(preparedOf)
        key      <- encode(CqlCodecs.int, 1).map(Value.Present(_))
        current  <- c.ask(executeKey(prepared.id, prepared.resultMetadataId, key)).flatMap(rowsOf)
        _        <- IO(assertEquals(current._1.columns, None))
        _        <- run(c, s"ALTER TABLE $ks.t ADD extra text")
        stale    <- c.exchange(executeKey(prepared.id, prepared.resultMetadataId, key))
        _        <- stale._2.message match
          case Response.Result(ResultBody.Rows(metadata, _)) =>
            checkMetadataChanged(c, protocol, prepared, key, stale._1, metadata)
          case Response.Error(error) =>
            error.kind match
              case ErrorKind.Unprepared(_) => reprepare(c, cql, prepared, key)
              case _                       => failWith(s"stale EXECUTE answered $error")
          case other => failWith(s"stale EXECUTE answered $other")
      yield ()
    }
  }

  scenario("v5 per-request keyspace: QUERY and PREPARE work without USE", V5Only) { protocol =>
    connection(protocol).use { c =>
      val ks = ksName("ks_perreq", protocol)
      for
        _ <- createKeyspace(c, ks)
        _ <- run(c, s"CREATE TABLE $ks.t (pk int PRIMARY KEY, v text)")
        _ <- run(c, s"INSERT INTO $ks.t (pk, v) VALUES (1, 'one')")
        // Without USE and without a keyspace in the request, the table name cannot resolve.
        unqualified <- c.ask(query("SELECT v FROM t WHERE pk = 1")).flatMap(errorOf)
        _           <- IO(assertEquals(unqualified.kind, ErrorKind.Invalid))
        queried     <- c
          .ask(
            Request.Query(
              "SELECT v FROM t WHERE pk = 1",
              QueryParameters(Consistency.One, keyspace = Some(ks))
            )
          )
          .flatMap(rowsOf)
        queriedRow  <- singleRow(queried._2)
        queriedText <- readCell(cellAt(queriedRow, 0), CqlCodecs.text)
        _           <- IO(assertEquals(queriedText, Some("one")))
        prepared    <- c
          .ask(Request.Prepare("SELECT v FROM t WHERE pk = ?", keyspace = Some(ks)))
          .flatMap(preparedOf)
        key         <- encode(CqlCodecs.int, 1).map(Value.Present(_))
        executed    <- c.ask(executeKey(prepared.id, prepared.resultMetadataId, key, false))
        executedRow <- rowsOf(executed).flatMap(rows => singleRow(rows._2))
        executedTxt <- readCell(cellAt(executedRow, 0), CqlCodecs.text)
        _           <- IO(assertEquals(executedTxt, Some("one")))
      yield ()
    }
  }

  if hasVectors then
    scenario("vector columns: bind metadata, insert and read back") { protocol =>
      connection(protocol).use { c =>
        val ks          = ksName("ks_vector", protocol)
        val floats      = List(1.5f, 2.5f, -3.0f)
        val words       = List("a", "bb")
        val floatVector = DataType.Vector(DataType.Float, 3)
        val textVector  = DataType.Vector(DataType.Varchar, 2)
        val floatCodec  =
          CqlCodecs.vector(CqlCodecs.float, 3, DataType.valueLengthIfFixed(DataType.Float))
        val textCodec = CqlCodecs.vector(CqlCodecs.text, 2, None)
        for
          _ <- createKeyspace(c, ks)
          _ <- run(
            c,
            s"CREATE TABLE $ks.vecs (pk int PRIMARY KEY, v vector<float, 3>, w vector<text, 2>)"
          )
          prepared <- c
            .ask(Request.Prepare(s"INSERT INTO $ks.vecs (pk, v, w) VALUES (?, ?, ?)"))
            .flatMap(preparedOf)
          _ <- IO(
            assertEquals(
              prepared.metadata.columns.map(_.dataType),
              List(DataType.Int, floatVector, textVector)
            )
          )
          pk       <- encode(CqlCodecs.int, 1).map(Value.Present(_))
          v        <- encode(floatCodec, floats).map(Value.Present(_))
          w        <- encode(textCodec, words).map(Value.Present(_))
          inserted <- c.ask(
            Request.Execute(
              prepared.id,
              prepared.resultMetadataId,
              QueryParameters(Consistency.One, QueryValues.Positional(List(pk, v, w)))
            )
          )
          _        <- resultOf(inserted).map(assertEquals(_, ResultBody.Void))
          selected <- c.exchange(query(s"SELECT * FROM $ks.vecs WHERE pk = 1"))
          _        <- save(protocol, "rows-vector", selected._1)
          rows     <- rowsOf(selected._2.message)
          columns  <- metadataColumns(rows._1)
          _        <- IO(
            assertEquals(
              columns.map(col => col.name -> col.dataType).toMap,
              Map("pk" -> DataType.Int, "v" -> floatVector, "w" -> textVector)
            )
          )
          row   <- singleRow(rows._2)
          readV <- cellNamed(columns, row, "v").flatMap(readCell(_, floatCodec))
          readW <- cellNamed(columns, row, "w").flatMap(readCell(_, textCodec))
          _     <- IO(assertEquals((readV, readW), (Some(floats), Some(words))))
        yield ()
      }
    }

  // ---- helpers ----------------------------------------------------------------------------

  private def label(protocol: ProtocolVersion): String = s"v${protocol.number}"

  /** The fixture folder of a protocol: `<version>` for v4, `<version>-v5` for v5. */
  private def folder(protocol: ProtocolVersion): String = protocol match
    case ProtocolVersion.V4 => version
    case ProtocolVersion.V5 => s"$version-v5"

  /** Saves a response envelope of `protocol` as a fixture. Only envelopes of that protocol. */
  private def save(
      protocol: ProtocolVersion,
      name: String,
      envelope: Envelope
  ): IO[Unit] =
    Fixtures.save(folder(protocol), name, envelope)

  /** A keyspace or table name per protocol, so the two runs of a scenario do not collide. */
  private def ksName(base: String, protocol: ProtocolVersion): String =
    s"${base}_${label(protocol)}"

  /** A text of exactly 8 KiB, distinct per row. */
  private def bodyOf(i: Int): String = s"row-$i-".padTo(8 * 1024, 'x')

  /** A QUERY with consistency ONE and no other parameters. */
  private def query(cql: String, consistency: Consistency = Consistency.One): Request =
    Request.Query(cql, QueryParameters(consistency))

  /** An EXECUTE binding one key. `metadataId` is the result metadata id: `None` in v4. */
  private def executeKey(
      id: ByteVector,
      metadataId: Option[ByteVector],
      key: Value,
      skipMetadata: Boolean = true
  ): Request =
    Request.Execute(
      id,
      metadataId,
      QueryParameters(
        Consistency.One,
        QueryValues.Positional(List(key)),
        skipMetadata = skipMetadata
      )
    )

  private def createKeyspaceCql(ks: String): String =
    s"CREATE KEYSPACE $ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"

  private def createKeyspace(c: RawConnection, ks: String): IO[Unit] =
    run(c, createKeyspaceCql(ks)).void

  /** Runs DDL or DML and returns the result body, failing when the server answers ERROR. */
  private def run(c: RawConnection, cql: String): IO[ResultBody] =
    c.ask(query(cql)).flatMap(resultOf)

  private def failWith[A](message: String): IO[A] = IO.raiseError(new AssertionError(message))

  private def resultOf(response: Response): IO[ResultBody] = response match
    case Response.Result(body) => IO.pure(body)
    case Response.Error(error) => failWith(s"server answered ${error.kind}: ${error.message}")
    case other                 => failWith(s"expected RESULT, got $other")

  private def rowsOf(response: Response): IO[Rows] = response match
    case Response.Result(ResultBody.Rows(metadata, rows)) => IO.pure((metadata, rows))
    case other                                            => failWith(s"expected Rows, got $other")

  /** What a PREPARED result carries: the statement id, the result metadata id (v5), the bind
    * metadata and the result columns.
    */
  private final case class PreparedStatement(
      id: ByteVector,
      resultMetadataId: Option[ByteVector],
      metadata: PreparedMetadata,
      resultMetadata: RowsMetadata
  )

  private def preparedOf(response: Response): IO[PreparedStatement] = response match
    case Response.Result(ResultBody.Prepared(id, resultId, metadata, resultMetadata)) =>
      IO.pure(PreparedStatement(id, resultId, metadata, resultMetadata))
    case other => failWith(s"expected Prepared, got $other")

  private def errorOf(response: Response): IO[ErrorBody] = response match
    case Response.Error(error) => IO.pure(error)
    case other                 => failWith(s"expected ERROR, got $other")

  private def metadataColumns(metadata: RowsMetadata): IO[List[ColumnSpec]] =
    IO.fromOption(metadata.columns)(new AssertionError("RESULT has no column specs"))

  private def singleRow(rows: Vector[Vector[Option[ByteVector]]]): IO[Vector[Option[ByteVector]]] =
    rows match
      case Vector(row) => IO.pure(row)
      case other       => failWith(s"expected one row, got ${other.size}")

  private def cellAt(row: Vector[Option[ByteVector]], index: Int): Option[ByteVector] =
    row.lift(index).flatten

  /** The cell of the column called `name`, found through the column specs of the result. */
  private def cellNamed(
      columns: List[ColumnSpec],
      row: Vector[Option[ByteVector]],
      name: String
  ): IO[Option[ByteVector]] =
    columns.indexWhere(_.name == name) match
      case -1    => failWith(s"no column $name in ${columns.map(_.name)}")
      case index => IO.pure(cellAt(row, index))

  /** Follows paging states from `state` until the server stops sending one. */
  private def followPages(
      c: RawConnection,
      cql: String,
      pageSize: Int,
      state: Option[ByteVector],
      soFar: Vector[Rows]
  ): IO[Vector[Rows]] =
    state match
      case None                              => IO.pure(soFar)
      case Some(_) if soFar.size >= MaxPages =>
        failWith(s"more than $MaxPages pages")
      case Some(_) =>
        c.ask(
          Request.Query(
            cql,
            QueryParameters(Consistency.One, pageSize = Some(pageSize), pagingState = state)
          )
        ).flatMap(rowsOf)
          .flatMap { page =>
            followPages(c, cql, pageSize, page._1.pagingState, soFar :+ page)
          }

  /** The stale EXECUTE was answered with Rows: the server sent the new metadata and a new id.
    * Checks that the rows carry the new column `extra`, and that the new id works without metadata.
    */
  private def checkMetadataChanged(
      c: RawConnection,
      protocol: ProtocolVersion,
      prepared: PreparedStatement,
      key: Value,
      stale: Envelope,
      metadata: RowsMetadata
  ): IO[Unit] =
    for
      _     <- save(protocol, "rows-metadata-changed", stale)
      newId <- IO.fromOption(metadata.newMetadataId)(
        new AssertionError("stale EXECUTE returned Rows without a new metadata id")
      )
      _       <- IO(assertNotEquals(Some(newId), prepared.resultMetadataId))
      columns <- metadataColumns(metadata)
      _       <- IO(assert(columns.exists(_.name == "extra"), s"columns: ${columns.map(_.name)}"))
      _       <- IO(assertEquals(metadata.columnCount, 3))
      fresh   <- c.ask(executeKey(prepared.id, Some(newId), key)).flatMap(rowsOf)
      _       <- IO(assertEquals(fresh._1.columns, None))
      _       <- IO(assertEquals(fresh._1.newMetadataId, None))
    yield ()

  /** The stale EXECUTE was answered with UNPREPARED: prepares again, and the new result metadata id
    * must differ from the old one and describe `extra`.
    */
  private def reprepare(
      c: RawConnection,
      cql: String,
      prepared: PreparedStatement,
      key: Value
  ): IO[Unit] =
    for
      again <- c.ask(Request.Prepare(cql)).flatMap(preparedOf)
      _     <- IO(assertNotEquals(again.resultMetadataId, prepared.resultMetadataId))
      _     <- IO(assert(again.resultMetadataId.isDefined, "re-prepared statement has no id"))
      _     <- IO(
        assert(
          again.resultMetadata.columns.exists(_.exists(_.name == "extra")),
          s"re-prepared columns: ${again.resultMetadata.columns}"
        )
      )
      fresh <- c.ask(executeKey(again.id, again.resultMetadataId, key)).flatMap(rowsOf)
      _     <- IO(assertEquals(fresh._1.newMetadataId, None))
      _     <- IO(assertEquals(fresh._1.columns, None))
    yield ()

  /** Checks that a row has one cell per column, and each cell reads back as expected. */
  private def encode[A](codec: Codec[A], value: A): IO[ByteVector] =
    RawConnection.attempt(codec.encode(value)).map(_.bytes)

  private def decode[A](codec: Codec[A], bytes: ByteVector): IO[A] =
    RawConnection.attempt(codec.complete.decodeValue(bytes.bits))

  /** `None` for a null cell, otherwise the decoded value. */
  private def readCell[A](cell: Option[ByteVector], codec: Codec[A]): IO[Option[A]] =
    cell match
      case Some(bytes) => decode(codec, bytes).map(Some(_))
      case None        => IO.pure(None)

  private def expectCell[A](
      name: String,
      cell: Option[ByteVector],
      codec: Codec[A],
      expected: Option[A]
  ): IO[Unit] =
    readCell(cell, codec).map(actual => assertEquals(actual, expected, s"column $name"))

  private def expectAbsent(name: String)(cell: Option[ByteVector]): IO[Unit] =
    IO(assertEquals(cell, None, s"column $name"))

  /** One column of the all-types table: the value it is written with, and how its cell is read
    * back.
    */
  private final case class Column(
      name: String,
      dataType: DataType,
      input: IO[Value],
      expect: Option[ByteVector] => IO[Unit]
  )

  private def scalar[A](name: String, dataType: DataType, codec: Codec[A], value: A): Column =
    Column(
      name,
      dataType,
      encode(codec, value).map(Value.Present(_)),
      cell => expectCell(name, cell, codec, Some(value))
    )

  private def nullColumn(name: String, dataType: DataType): Column =
    Column(name, dataType, IO.pure(Value.Null), expectAbsent(name))

  private def unsetColumn(name: String, dataType: DataType): Column =
    Column(name, dataType, IO.pure(Value.Unset), expectAbsent(name))

  /** A tuple or UDT value of an `int` and a `text` component, written through `components`. */
  private def intTextComponents(
      name: String,
      dataType: DataType,
      number: Int,
      text: String
  ): Column =
    Column(
      name,
      dataType,
      (encode(CqlCodecs.int, number), encode(CqlCodecs.text, text)).tupled
        .flatMap { case (n, t) => encode(CqlCodecs.components, List(Some(n), Some(t))) }
        .map(Value.Present(_)),
      cell =>
        cell match
          case None        => failWith(s"column $name is null")
          case Some(bytes) =>
            decode(CqlCodecs.components, bytes).flatMap {
              case List(n, t) =>
                expectCell(s"$name.0", n, CqlCodecs.int, Some(number)) *>
                  expectCell(s"$name.1", t, CqlCodecs.text, Some(text))
              case other => failWith(s"column $name has ${other.size} components, expected 2")
            }
    )

  /** Every column of the all-types table, in table order (which is also the bind-marker order). */
  private def allTypeColumns(ks: String): List[Column] =
    List(
      scalar("pk", DataType.Int, CqlCodecs.int, 1),
      scalar("c_ascii", DataType.Ascii, CqlCodecs.ascii, "plain ascii"),
      scalar("c_bigint", DataType.Bigint, CqlCodecs.bigint, 1234567890123L),
      nullColumn("c_blob", DataType.Blob),
      scalar("c_boolean", DataType.Boolean, CqlCodecs.boolean, true),
      scalar("c_date", DataType.Date, CqlCodecs.date, LocalDate.of(2024, 2, 29)),
      scalar("c_decimal", DataType.Decimal, CqlCodecs.decimal, BigDecimal("-12345.678")),
      scalar("c_double", DataType.Double, CqlCodecs.double, 3.141592653589793),
      scalar("c_duration", DataType.Duration, CqlCodecs.duration, CqlDuration(1, 2, 3000000000L)),
      scalar("c_float", DataType.Float, CqlCodecs.float, 2.5f),
      scalar("c_inet", DataType.Inet, CqlCodecs.inet, (ip"10.0.0.1": IpAddress)),
      scalar("c_int", DataType.Int, CqlCodecs.int, 42),
      scalar("c_smallint", DataType.Smallint, CqlCodecs.smallint, 1234.toShort),
      scalar("c_text", DataType.Text, CqlCodecs.text, "héllo, text"),
      scalar("c_time", DataType.Time, CqlCodecs.time, LocalTime.of(12, 34, 56, 789000000)),
      scalar(
        "c_timestamp",
        DataType.Timestamp,
        CqlCodecs.timestamp,
        Instant.ofEpochMilli(1700000000123L)
      ),
      scalar(
        "c_timeuuid",
        DataType.Timeuuid,
        CqlCodecs.timeuuid,
        UUID.fromString("a0e7fbb0-7bd3-11ee-8f4b-0242ac120002")
      ),
      scalar("c_tinyint", DataType.Tinyint, CqlCodecs.tinyint, 7.toByte),
      scalar(
        "c_uuid",
        DataType.Uuid,
        CqlCodecs.uuid,
        UUID.fromString("123e4567-e89b-42d3-a456-426614174000")
      ),
      scalar("c_varchar", DataType.Varchar, CqlCodecs.text, "varchar value"),
      scalar(
        "c_varint",
        DataType.Varint,
        CqlCodecs.varint,
        BigInt("-123456789012345678901234567890")
      ),
      scalar("c_list", DataType.List(DataType.Int), CqlCodecs.list(CqlCodecs.int), List(1, 2, 3)),
      unsetColumn("c_set", DataType.Set(DataType.Text)),
      scalar(
        "c_map",
        DataType.Map(DataType.Text, DataType.Int),
        CqlCodecs.map(CqlCodecs.text, CqlCodecs.int),
        Map("one" -> 1, "two" -> 2)
      ),
      intTextComponents(
        "c_tuple",
        DataType.Tuple(List(DataType.Int, DataType.Text)),
        7,
        "seven"
      ),
      intTextComponents(
        "c_udt",
        DataType.Udt(ks, "point", List("x" -> DataType.Int, "label" -> DataType.Text)),
        9,
        "nine"
      ),
      scalar(
        "c_nested",
        DataType.List(DataType.List(DataType.Int)),
        CqlCodecs.list(CqlCodecs.list(CqlCodecs.int)),
        List(List(1, 2), List(3))
      )
    )

  /** The columns in the order of `metadata`, so that cell `i` of a row matches `result(i)`. */
  private def orderLike(columns: List[Column], metadata: List[ColumnSpec]): List[Column] =
    metadata.flatMap(spec => columns.find(_.name == spec.name))

  /** Checks that a row has one cell per column, and each cell reads back as expected. */
  private def checkRow(columns: List[Column], row: Vector[Option[ByteVector]]): IO[Unit] =
    IO(assertEquals(row.size, columns.size)) *>
      columns.zip(row.toList).traverse_ { case (column, cell) => column.expect(cell) }

class Cassandra41Scenarios extends ProtocolScenarios("cassandra:4.1", "4.1")
class Cassandra50Scenarios extends ProtocolScenarios("cassandra:5.0", "5.0")
