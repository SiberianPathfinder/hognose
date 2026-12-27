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

package hognose.protocol

import scodec.bits.ByteVector

/** A bound value as sent in QUERY/EXECUTE/BATCH (spec §3 `[value]`).
  *
  * Encoded as an `[int]` length followed by the bytes: `-1` means null, `-2` means "not set" (the
  * column keeps its current value). Any other negative length is a protocol error.
  */
enum Value:
  case Present(bytes: ByteVector)
  case Null
  case Unset
