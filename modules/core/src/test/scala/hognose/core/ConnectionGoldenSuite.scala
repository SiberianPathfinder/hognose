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

package hognose.core

import cats.effect.IO
import com.comcast.ip4s.*
import scodec.bits.*
import hognose.protocol.Consistency
import hognose.protocol.ProtocolVersion.{V4, V5}
import hognose.protocol.message.{ErrorBody, ErrorKind, WriteType}

/** Pure parts of the connection layer: version choice, SASL PLAIN tokens, error messages. Do not
  * edit to make an implementation pass.
  */
class ConnectionGoldenSuite extends munit.CatsEffectSuite:

  private def supported(versions: String*): Map[String, List[String]] =
    Map("PROTOCOL_VERSIONS" -> versions.toList, "CQL_VERSION" -> List("3.4.7"))

  test("chooseVersion: the highest of v5 and v4 the server lists"):
    assertEquals(Connection.chooseVersion(supported("3/v3", "4/v4", "5/v5"), None), V5)
    assertEquals(Connection.chooseVersion(supported("3/v3", "4/v4", "5/v5", "6/v6-beta"), None), V5)
    assertEquals(Connection.chooseVersion(supported("3/v3", "4/v4", "5/v5-beta"), None), V4)
    assertEquals(Connection.chooseVersion(supported("4/v4"), None), V4)

  test("chooseVersion: v4 when PROTOCOL_VERSIONS is missing (Cassandra 3.x, ScyllaDB)"):
    assertEquals(Connection.chooseVersion(Map("CQL_VERSION" -> List("3.4.4")), None), V4)

  test("chooseVersion: a pinned version wins"):
    assertEquals(Connection.chooseVersion(supported("4/v4", "5/v5"), Some(V4)), V4)
    assertEquals(Connection.chooseVersion(supported("4/v4"), Some(V5)), V5)

  test("plainText: the initial response is NUL username NUL password; challenges fail"):
    val auth = Authenticator.plainText[IO]("cassandra", "secret")
    for
      session <- auth.session("org.apache.cassandra.auth.PasswordAuthenticator")
      initial <- session.initialResponse
      _ = assertEquals(
        initial,
        Some(
          hex"00" ++ ByteVector("cassandra".getBytes("UTF-8")) ++ hex"00" ++ ByteVector(
            "secret".getBytes("UTF-8")
          )
        )
      )
      challenge <- session.evaluateChallenge(Some(hex"01")).attempt
      _ = assert(challenge.isLeft, s"a challenge must fail PLAIN, got $challenge")
      _ <- session.onSuccess(None)
    yield ()

  test("plainText: credentials that are not valid UTF-16 fail the session"):
    Authenticator
      .plainText[IO]("user", "\ud800")
      .session("x")
      .flatMap(_.initialResponse)
      .attempt
      .map { r =>
        assert(r.isLeft, s"expected a failure, got $r")
      }

  private val remote = SocketAddress(ip"10.0.0.1", port"9042")

  test("CassandraError message: kind, remote, server message, details, statement"):
    val unavailable = CassandraError(
      remote,
      ErrorBody(ErrorKind.Unavailable(Consistency.Quorum, 3, 1), "Cannot achieve consistency"),
      Some("SELECT * FROM ks.t")
    )
    val message = unavailable.getMessage
    for part <- List(
        "Unavailable",
        "10.0.0.1:9042",
        "Cannot achieve consistency",
        "QUORUM",
        "3",
        "1",
        "SELECT * FROM ks.t"
      )
    do assert(message.contains(part), s"'$part' missing from: $message")
    assertEquals(unavailable.kind, ErrorKind.Unavailable(Consistency.Quorum, 3, 1))

  test("CassandraError message: write type and prepared id in hex"):
    val timeout = CassandraError(
      remote,
      ErrorBody(ErrorKind.WriteTimeout(Consistency.One, 0, 1, WriteType.Cas, Some(2)), "timed out"),
      None
    ).getMessage
    for part <- List("WriteTimeout", "CAS", "timed out") do
      assert(timeout.contains(part), s"'$part' missing from: $timeout")
    val unprepared =
      CassandraError(
        remote,
        ErrorBody(ErrorKind.Unprepared(hex"cafe"), "unknown id"),
        None
      ).getMessage
    assert(unprepared.contains("cafe"), unprepared)
