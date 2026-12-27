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
import fs2.Stream
import fs2.io.file.{Files, Path}
import hognose.protocol.frame.Envelope

/** Saves raw server responses for the protocol unit tests, which replay them without Docker.
  *
  * Only active when the environment has `CAPTURE_FIXTURES=1`. Each fixture is one response frame
  * (header and body) as a single line of hex, in `<dir>/<cassandra-version>/<name>.hex`, where
  * `<dir>` comes from the `hognose.fixtures` system property set by the build.
  */
object Fixtures:
  private val enabled: Boolean = sys.env.get("CAPTURE_FIXTURES").contains("1")

  def save(version: String, name: String, envelope: Envelope): IO[Unit] =
    sys.props.get("hognose.fixtures") match
      case Some(dir) if enabled =>
        val folder = Path(dir) / version
        RawConnection.attempt(Envelope.codec().encode(envelope)).flatMap { bits =>
          Files[IO].createDirectories(folder) *>
            Stream(bits.bytes.toHex + "\n")
              .through(Files[IO].writeUtf8(folder / s"$name.hex"))
              .compile
              .drain
        }
      case _ => IO.unit
