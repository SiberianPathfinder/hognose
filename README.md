# hognose

[![CI](https://github.com/SiberianPathfinder/hognose/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/SiberianPathfinder/hognose/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/io.github.siberianpathfinder/hognose-cql_3)](https://central.sonatype.com/artifact/io.github.siberianpathfinder/hognose-cql_3)
[![License](https://img.shields.io/github/license/SiberianPathfinder/hognose)](LICENSE)

A native Cassandra client for Scala 3 and the Typelevel stack (cats-effect, fs2, scodec), with no
DataStax driver underneath. Protocol v4 and v5, LZ4, TLS, authentication, prepared statements,
paging, batches, LWT, a token-aware cluster session with retries and speculative execution, and
otel4s telemetry. Tested against Cassandra 4.1 and 5.0.

```scala
libraryDependencies += "io.github.siberianpathfinder" %% "hognose-cql" % "0.1.0-RC1"
```

Scala 3.3 or later, on the JVM, Java 17 or later.

## Status

A release candidate: try it, and please report what breaks. Until 1.0 the API may change between
minor versions (0.1 to 0.2), but not between patch versions (0.1.0 to 0.1.1).

## Queries

Codecs in `cql"..."` become bind markers, and the statement is typechecked against the server's
metadata when it is prepared.

```scala
import cats.effect.{IO, IOApp}
import com.comcast.ip4s.*
import hognose.cql.*
import hognose.cql.codec.all.*

final case class User(id: Int, name: String)

object Example extends IOApp.Simple:
  val user: Codec[User] = (int *: text).to[User]

  val insert = cql"INSERT INTO users (id, name) VALUES ($user)".command
  val byId   = cql"SELECT id, name FROM users WHERE id = $int".query(user)
  val all    = cql"SELECT id, name FROM users".query(user)

  def run: IO[Unit] =
    Session
      .single[IO](SocketAddress(host"localhost", port"9042"), SessionConfig[IO](keyspace = Some("shop")))
      .use { session =>
        for
          _     <- session.execute(insert)(User(1, "Ada"))
          one   <- session.unique(byId)(1)         // exactly one row
          maybe <- session.option(byId)(42)        // at most one
          names <- session.stream(all)(Void).map(_.name).compile.toList // page by page
          _     <- session.execute(Batch.logged(insert(User(2, "Bo")), insert(User(3, "Cy"))))
          _     <- IO.println((one, maybe, names))
        yield ()
      }
```

## Types

`import hognose.cql.codec.all.*` has a codec for every CQL type, named after the type:

| CQL | Scala |
|---|---|
| `ascii`, `text`, `varchar` | `String` |
| `boolean` | `Boolean` |
| `tinyint`, `smallint`, `int` | `Byte`, `Short`, `Int` |
| `bigint`, `counter` | `Long` |
| `float`, `double` | `Float`, `Double` |
| `varint`, `decimal` | `BigInt`, `BigDecimal` |
| `uuid`, `timeuuid` | `java.util.UUID` |
| `timestamp`, `date`, `time` | `java.time.Instant`, `LocalDate`, `LocalTime` |
| `duration` | `CqlDuration` |
| `blob` | `scodec.bits.ByteVector` |
| `inet` | `com.comcast.ip4s.IpAddress` |
| `list(a)`, `set(a)`, `map(k, v)` | `List[A]`, `Set[A]`, `Map[K, V]` |
| `tuple(a *: b)` | `(A, B)` |
| `vector(a, n)`, Cassandra 5.0 | `List[A]` |

Codecs reject null: use `.opt` for a column that may be null, such as `text.opt` for an
`Option[String]`. To write to some columns only, `.settable` leaves a column as it is with
`Settable.Unset`.

A user-defined type lists its fields in the order the server has them:

```scala
final case class Address(street: String, zip: Option[Int])

val address: ValueCodec[Address] =
  udt("shop", "address")(field("street", text) *: field("zip", int.opt)).to[Address]

val move = cql"UPDATE customers SET home = $address WHERE id = $int".command
```

## Conditional writes

`executeConditional` tells whether a lightweight transaction applied and, if not, what was there:

```scala
val register = cql"INSERT INTO users (id, name) VALUES ($user) IF NOT EXISTS".command

session.executeConditional(register, user)(User(1, "Ada")).flatMap {
  case Conditional.Applied              => IO.println("registered")
  case Conditional.NotApplied(existing) => IO.println(s"taken by $existing")
}
```

## Errors

Failures are raised in `F`:

| Exception | When |
|---|---|
| `CassandraError` | the server answered with an error; `kind` tells which |
| `ConnectionException` | the connection failed: closed, timed out, TLS, authentication |
| `NoNodeAvailable` | no node of the cluster could run the request; `errors` has each attempt |
| `TypecheckException` | the codecs do not fit the statement's types on the server |
| `EncodeException`, `DecodeException` | a value could not be written or read |
| `UnexpectedRowCount` | `unique` or `option` got another number of rows |

`TypecheckException` and the rows below it are `CqlException`s: the code does not fit the schema or
the data, so retrying does not help.

```scala
import hognose.core.CassandraError
import hognose.protocol.message.ErrorKind

session.execute(insert)(User(1, "Ada")).void.recoverWith {
  case e: CassandraError if e.kind == ErrorKind.Overloaded => IO.println("try again later")
}
```

After a `RequestTimeout` or a connection that broke in flight, a write may still have been applied.

## A cluster

```scala
import hognose.cql.cluster.{ClusterConfig, LoadBalancing}

Session.cluster[IO](
  List(SocketAddress(host"10.0.0.1", port"9042"), SocketAddress(host"10.0.0.2", port"9042")),
  SessionConfig[IO](keyspace = Some("shop")),
  ClusterConfig(loadBalancing = LoadBalancing(localDatacenter = Some("dc1")))
)
```

Without `localDatacenter`, requests go to the data center of the first node that answers: set it when
the cluster has more than one.

A failed request is retried only when that is safe. Say so for the statements that may run twice;
only those are retried when the connection breaks after sending or a node is overloaded, or run
speculatively:

```scala
val rename = cql"UPDATE users SET name = $text WHERE id = $int".command
  .withOptions(_.copy(idempotent = Some(true)))
```

## Authentication and TLS

```scala
import cats.effect.Resource
import fs2.io.file.Path
import fs2.io.net.Network
import hognose.core.{Authenticator, ConnectionConfig, TlsConfig}

def secure(user: String, password: String, storePassword: String): Resource[IO, Session[IO]] =
  for
    context <- Resource.eval(
      Network[IO].tlsContext.fromKeyStoreFile(
        Path("truststore.p12"),
        storePassword.toCharArray,
        storePassword.toCharArray
      )
    )
    connection = ConnectionConfig[IO](
      authenticator = Some(Authenticator.plainText[IO](user, password)),
      tls = Some(TlsConfig[IO](context))
    )
    session <- Session.cluster[IO](contactPoints, SessionConfig[IO](connection = connection))
  yield session
```

Certificates are checked to name the node. Nodes other than the contact points are reached by IP
address, so each certificate must list its node's IP as a subject alternative name; if yours do not,
`TlsConfig(context, verifyHostname = false)` keeps only the check of the chain of trust. Without TLS
the password crosses the network in clear text.

## Telemetry

Off by default. Give the session [otel4s](https://typelevel.org/otel4s/) providers to turn it on:

```scala
Telemetry.fromProviders(otel.tracerProvider, otel.meterProvider).flatMap { telemetry =>
  Session
    .cluster[IO](
      contactPoints,
      SessionConfig[IO](keyspace = Some("shop"), telemetry = Some(telemetry))
    )
    .use(program)
}
```

Every request gets a client span and is counted in `db.client.operation.duration`; open connections
and requests in flight are reported per node. Names follow the OpenTelemetry semantic conventions
for databases.

Spans carry the statement text. Bind values are never in it, but literals written into the
statement are; `captureQueryText = false` leaves the text out, along with the messages of errors and
server warnings, which can quote it.

## Any statement, untyped

For consoles and tools that do not know the columns in advance:

```scala
session.run("SELECT * FROM system.local").flatMap {
  case Outcome.Rows(columns, rows, next, _) =>
    IO.println(rows.map(_.map(_.fold("null")(_.toCql)).mkString(" | ")).mkString("\n"))
  case other => IO.println(other)
}
```

## A log of the wire

```scala
import hognose.core.{ConnectionConfig, WireListener}

SessionConfig[IO](connection = ConnectionConfig[IO](wire = Some(WireListener[IO](e => IO.println(e.render)))))
// #1 → [3] QUERY 45 B: SELECT id, name FROM users LOCAL_ONE page=5000
// #1 ← [3] RESULT 61 B in 1.42 ms: Rows 3 × 2 columns
```

Passwords are never shown; bind values appear as their sizes unless the listener asks for them
(`WireListener(f, showValues = true)`).

## Modules

- `hognose-protocol`: codecs of the native protocol v4 and v5, frames, segments, LZ4.
- `hognose-core`: one connection: handshake, multiplexing, heartbeat, TLS, auth.
- `hognose-cql`: sessions, codecs, `cql"..."`, the cluster.

## Running the tests

`sbt testFull` runs everything and needs Docker: the integration suites start Cassandra 4.1 and 5.0
in containers. To use the Docker daemon of another machine, add `-Dhognose.docker=192.168.1.50`.
Without Docker, run the unit tests: `sbt protocol/testFull core/testFull cql/testFull`.

## License

hognose is released under the [Apache License 2.0](LICENSE).

Apache Cassandra and Cassandra are trademarks of the Apache Software Foundation. hognose is an
independent project, not affiliated with or endorsed by the Foundation.
