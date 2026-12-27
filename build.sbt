ThisBuild / scalaVersion     := "3.3.8"
ThisBuild / organization     := "io.github.siberianpathfinder"
ThisBuild / organizationName := "hognose contributors"
ThisBuild / licenses         := List(License.Apache2)
ThisBuild / Keys.startYear   := Some(2026)
ThisBuild / versionScheme    := Some("early-semver")
ThisBuild / homepage         := Some(uri("https://github.com/SiberianPathfinder/hognose"))
ThisBuild / scmInfo          := Some(
  ScmInfo(
    uri("https://github.com/SiberianPathfinder/hognose"),
    "scm:git:https://github.com/SiberianPathfinder/hognose.git",
    "scm:git:git@github.com:SiberianPathfinder/hognose.git"
  )
)
ThisBuild / developers := List(
  Developer(
    "SiberianPathfinder",
    "Semyon Lapshin",
    "siberianpathfinder@gmail.com",
    uri("https://github.com/SiberianPathfinder")
  )
)

// Runs the Docker suites (and the benchmarks' node) on another machine's daemon:
// `sbt -Dhognose.docker=192.168.1.50 test`, or HOGNOSE_DOCKER=192.168.1.50 in the
// environment. A bare host means its unencrypted TCP port 2375; `host:port` or a full `tcp://` URL
// pick another. Testcontainers then reaches the containers' mapped ports at that host too. The
// strategy override wins over a `docker.client.strategy` in ~/.testcontainers.properties, which
// Testcontainers would otherwise try before DOCKER_HOST.
lazy val remoteDocker: Option[String] =
  sys.props
    .get("hognose.docker")
    .orElse(sys.env.get("HOGNOSE_DOCKER"))
    .map(_.trim)
    .filter(_.nonEmpty)
    .map {
      case url if url.contains("://")         => url
      case hostPort if hostPort.contains(":") => s"tcp://$hostPort"
      case host                               => s"tcp://$host:2375"
    }

ThisBuild / envVars ++= remoteDocker.toList.flatMap { host =>
  List(
    "DOCKER_HOST"                           -> host,
    "TESTCONTAINERS_DOCKER_CLIENT_STRATEGY" ->
      "org.testcontainers.dockerclient.EnvironmentAndSystemPropertyClientProviderStrategy"
  )
}.toMap

lazy val root = rootProject
  .aggregate(protocol, protocolIt, core, coreIt, cql, cqlIt, bench)
  .settings(
    name           := "hognose",
    publish / skip := true
  )

lazy val protocol = project
  .in(file("modules/protocol"))
  .settings(
    name        := "hognose-protocol",
    description := "Codecs of the Cassandra native protocol v4 and v5 for Scala 3",
    libraryDependencies ++= Seq(
      "org.scodec"    %% "scodec-core"       % V.scodecCore,
      "org.scodec"    %% "scodec-bits"       % V.scodecBits,
      "co.fs2"        %% "fs2-core"          % V.fs2,
      "com.comcast"   %% "ip4s-core"         % V.ip4s,
      "org.scalameta" %% "munit"             % V.munit   % Test,
      "org.typelevel" %% "munit-cats-effect" % V.munitCE % Test,
      "org.scalameta" %% "munit-scalacheck"  % V.munitSC % Test,
      // only to check the pure-Scala LZ4 against the reference implementation
      "at.yawk.lz4" % "lz4-java" % V.lz4Java % Test
    ),
    mimaPreviousArtifacts := Set.empty
  )

lazy val protocolIt = project
  .in(file("modules/protocol-it"))
  .dependsOn(protocol % "test->test")
  .settings(
    name           := "hognose-protocol-it",
    publish / skip := true,
    libraryDependencies ++= Seq(
      "co.fs2"        %% "fs2-io"                     % V.fs2            % Test,
      "org.typelevel" %% "munit-cats-effect"          % V.munitCE        % Test,
      "com.dimafeng"  %% "testcontainers-scala-munit" % V.testcontainers % Test
    ),
    Test / fork := true,
    // Where IT runs write captured server responses when CAPTURE_FIXTURES=1; the protocol unit
    // tests replay them from there without Docker.
    Test / javaOptions += s"-Dhognose.fixtures=${(protocol / baseDirectory).value / "src/test/resources/fixtures"}"
  )

lazy val core = project
  .in(file("modules/core"))
  .dependsOn(protocol % "compile->compile;test->test")
  .settings(
    name        := "hognose-core",
    description := "A connection to a Cassandra node for cats-effect and fs2",
    // the DRIVER_VERSION a connection reports by default
    Compile / sourceGenerators += Def.task {
      val file = (Compile / sourceManaged).value / "hognose" / "core" / "BuildInfo.scala"
      IO.write(
        file,
        s"""package hognose.core
           |
           |private[core] object BuildInfo:
           |  val version: String = "${version.value}"
           |""".stripMargin
      )
      Seq(file)
    }.taskValue,
    libraryDependencies ++= Seq(
      "co.fs2" %% "fs2-io" % V.fs2,
      // scaladoc fails without it, leaving the javadoc jar empty: fs2 is annotated with it
      "org.typelevel" %% "scalac-compat-annotation" % V.scalacCompat % Provided,
      "org.scalameta" %% "munit"                    % V.munit        % Test,
      "org.typelevel" %% "munit-cats-effect"        % V.munitCE      % Test
    ),
    mimaPreviousArtifacts := Set.empty
  )

lazy val coreIt = project
  .in(file("modules/core-it"))
  .dependsOn(core % "test->test", protocolIt % "test->test")
  .settings(
    name           := "hognose-core-it",
    publish / skip := true,
    libraryDependencies ++= Seq(
      "org.typelevel" %% "munit-cats-effect"          % V.munitCE        % Test,
      "com.dimafeng"  %% "testcontainers-scala-munit" % V.testcontainers % Test
    ),
    Test / fork := true
  )

lazy val cql = project
  .in(file("modules/cql"))
  .dependsOn(core % "compile->compile;test->test", protocol % "compile->compile;test->test")
  .settings(
    name        := "hognose-cql",
    description := "A native Cassandra client for Scala 3 and the Typelevel stack",
    libraryDependencies ++= Seq(
      // twiddles 1.1.0 publishes munit as a compile dependency by mistake
      ("org.typelevel" %% "twiddles-core"       % V.twiddles).exclude("org.scalameta", "munit_3"),
      "org.typelevel"  %% "otel4s-core-trace"   % V.otel4s,
      "org.typelevel"  %% "otel4s-core-metrics" % V.otel4s,
      "org.typelevel"  %% "cats-effect-testkit" % V.catsEffect % Test,
      "org.typelevel" %% "otel4s-sdk-trace-testkit"   % V.otel4sSdk % Test,
      "org.typelevel" %% "otel4s-sdk-metrics-testkit" % V.otel4sSdk % Test,
      "org.scalameta" %% "munit"                      % V.munit     % Test,
      "org.typelevel" %% "munit-cats-effect"          % V.munitCE   % Test,
      "org.scalameta" %% "munit-scalacheck"           % V.munitSC   % Test
    ),
    mimaPreviousArtifacts := Set.empty
  )

lazy val cqlIt = project
  .in(file("modules/cql-it"))
  .dependsOn(cql % "test->test", protocolIt % "test->test")
  .settings(
    name           := "hognose-cql-it",
    publish / skip := true,
    libraryDependencies ++= Seq(
      "org.typelevel" %% "munit-cats-effect"          % V.munitCE        % Test,
      "com.dimafeng"  %% "testcontainers-scala-munit" % V.testcontainers % Test
    ),
    Test / fork := true
  )

lazy val bench = project
  .in(file("modules/bench"))
  .enablePlugins(JmhPlugin)
  .dependsOn(cql, protocolIt % "test->test")
  .settings(
    name           := "hognose-bench",
    publish / skip := true,
    libraryDependencies ++= Seq(
      "org.apache.cassandra" % "java-driver-core" % V.datastax,
      // lz4 compression of the DataStax driver
      "at.yawk.lz4"    % "lz4-java"                   % V.lz4Java,
      "org.slf4j"      % "slf4j-nop"                  % V.slf4j,
      "com.dimafeng"  %% "testcontainers-scala-core"  % V.testcontainers,
      "org.typelevel" %% "munit-cats-effect"          % V.munitCE        % Test,
      "com.dimafeng"  %% "testcontainers-scala-munit" % V.testcontainers % Test
    ),
    Test / fork := true,
    Jmh / fork  := true
  )
