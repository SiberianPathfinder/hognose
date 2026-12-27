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

package hognose.protocol.frame

import scodec.Attempt
import scodec.bits.ByteVector

/** Segment compression of protocol v5, negotiated in STARTUP (`COMPRESSION: lz4`). Unlike the v4
  * [[Compressor]], it sees whole segment payloads, and the uncompressed length travels in the
  * segment header rather than in the compressed bytes. See [[Lz4.segmentCompressor]].
  */
trait SegmentCompressor:
  /** Value of the STARTUP `COMPRESSION` option, e.g. `lz4`. */
  def name: String

  /** Compresses a whole payload (for lz4: one raw LZ4 block, without any length prefix). */
  def compress(bytes: ByteVector): Attempt[ByteVector]

  /** Decompresses into exactly `uncompressedLength` bytes; any other result is a failure. */
  def decompress(bytes: ByteVector, uncompressedLength: Int): Attempt[ByteVector]
