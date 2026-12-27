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

package hognose.protocol.message

import munit.FunSuite
import scodec.Attempt
import scodec.bits.ByteVector
import hognose.protocol.ProtocolVersion
import hognose.protocol.frame.Envelope

import java.io.File
import java.net.{JarURLConnection, URL}
import scala.io.Source
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** Replays the server responses captured by `protocol-it` (`fixtures/<version>/<name>.hex`).
  *
  * Each fixture is one response frame in hex. It must decode as a response, and re-encoding the
  * decoded body must give the original frame byte for byte. A fixture that does not round-trip is a
  * codec bug unless the difference is explained in a dedicated test below.
  */
class FixtureReplaySuite extends FunSuite:

  /** One captured frame, read from `url`. */
  private final case class Fixture(version: String, name: String, url: URL)

  /** Every `fixtures/<version>/<name>.hex` on the test classpath, found whether the test classes
    * are a directory or a jar (sbt packages them as a jar).
    */
  private val fixtures: List[Fixture] =
    Option(getClass.getClassLoader.getResource("fixtures")).toList
      .flatMap(listing)
      .filter(_.endsWith(".hex"))
      .sorted
      .flatMap { path =>
        path.split('/').toList match
          case List(version, file) =>
            Option(getClass.getClassLoader.getResource(s"fixtures/$path")).toList.map { url =>
              Fixture(version, file.stripSuffix(".hex"), url)
            }
          case _ => Nil
      }

  /** Paths of the fixtures relative to the `fixtures` resource, e.g. `4.1/ready.hex`. */
  private def listing(root: URL): List[String] =
    root.getProtocol match
      case "jar" =>
        root.openConnection match
          case jar: JarURLConnection =>
            jar.getJarFile.entries.asScala
              .map(_.getName)
              .filter(_.startsWith("fixtures/"))
              .map(_.stripPrefix("fixtures/"))
              .toList
          case _ => Nil
      case _ =>
        val versions = directories(new File(root.toURI))
        versions.flatMap { dir =>
          files(dir).filter(_.getName.endsWith(".hex")).map(f => s"${dir.getName}/${f.getName}")
        }

  private def directories(dir: File): List[File] =
    files(dir).filter(_.isDirectory)

  private def files(dir: File): List[File] =
    Option(dir.listFiles).toList.flatMap(_.toList)

  test("fixtures exist for both Cassandra versions"):
    val versions = fixtures.map(_.version).distinct.sorted
    assertEquals(versions, List("4.1", "4.1-v5", "5.0", "5.0-v5"))

  fixtures.foreach { fixture =>
    test(s"${fixture.version}/${fixture.name} decodes and re-encodes byte for byte"):
      val hex   = Using.resource(Source.fromURL(fixture.url))(_.mkString.trim)
      val bytes = ByteVector.fromHex(hex).getOrElse(fail(s"${fixture.url} is not hex"))

      val frame = check("frame")(Envelope.codec().decode(bytes.bits))
      assert(frame.remainder.isEmpty, s"${fixture.url} has trailing bytes")
      val envelope = frame.value
      // Folders ending in -v5 hold v5 frames; every other folder holds v4 frames.
      assertEquals(envelope.version, protocolOf(fixture.version))
      val body = check("response body")(Messages.decodeResponseEnvelope(envelope))

      val reencoded = check("re-encoded frame")(
        Messages.responseEnvelope(envelope.version, envelope.stream, body)
      )
      val encoded = check("frame bytes")(Envelope.codec().encode(reencoded))
      if modelOnly.contains(s"${fixture.version}/${fixture.name}") then
        // The server bytes differ from ours, but only in a way the model cannot express; the
        // decoded model must still be identical.
        assertEquals(check("re-decoded body")(Messages.decodeResponseEnvelope(reencoded)), body)
      else assertEquals(encoded.toByteVector.toHex, bytes.toHex)
  }

  /** Fixtures compared by decoded model instead of bytes.
    *
    * `rows-no-metadata`, in every folder (v4 and v5 alike): with No_metadata (0x04) the server also
    * sets Global_tables_spec (0x01) in the Rows flags, although no column specs follow, so the bit
    * describes nothing. A RowsMetadata with `columns = None` has no field for it, and the encoder
    * leaves it clear. The server flags are `0x05`, ours `0x04`; the decoded results agree.
    */
  private val modelOnly: Set[String] =
    Set(
      "4.1/rows-no-metadata",
      "4.1-v5/rows-no-metadata",
      "5.0/rows-no-metadata",
      "5.0-v5/rows-no-metadata"
    )

  /** The protocol version of the frames in a fixture folder: `<version>-v5` holds v5, others v4. */
  private def protocolOf(folder: String): ProtocolVersion =
    if folder.endsWith("-v5") then ProtocolVersion.V5 else ProtocolVersion.V4

  /** The value of `attempt`, or a test failure that names the step and the scodec error. */
  private def check[A](step: String)(attempt: Attempt[A]): A =
    attempt.fold(err => fail(s"$step failed: ${err.messageWithContext}"), identity)
