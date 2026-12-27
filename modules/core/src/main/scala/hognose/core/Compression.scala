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

import hognose.protocol.frame.{Compressor, Lz4, SegmentCompressor}

/** A compression algorithm offered in STARTUP (`COMPRESSION`), with its implementation for each
  * protocol version: v4 compresses envelope bodies, v5 whole segments.
  *
  * @param name
  *   the value of the STARTUP option, as the server lists it in SUPPORTED.
  */
final case class Compression(name: String, envelope: Compressor, segment: SegmentCompressor)

object Compression:
  /** LZ4, which every Cassandra since 2.0 and ScyllaDB support. */
  val lz4: Compression = Compression("lz4", Lz4.compressor, Lz4.segmentCompressor)
