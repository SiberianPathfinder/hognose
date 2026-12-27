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

/** Frame body compression negotiated in STARTUP (spec §5). Only the body is compressed, never the
  * header. See [[Lz4.compressor]].
  */
trait Compressor:
  /** Value of the STARTUP `COMPRESSION` option, e.g. `lz4`. */
  def name: String

  def compress(bytes: ByteVector): Attempt[ByteVector]

  /** The original bytes; fails, before allocating them, when they would be longer than `maxLength`.
    */
  def decompress(bytes: ByteVector, maxLength: Int = Int.MaxValue): Attempt[ByteVector]
