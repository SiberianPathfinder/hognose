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

package hognose.cql

import scodec.bits.{Bases, ByteVector}

/** Where the next page of a result starts, as the server encodes it. Pass it back with the same
  * statement and argument to continue. It can be stored or sent to a client as [[toBase64]].
  */
final case class PagingState(bytes: ByteVector):
  /** URL-safe base64 without padding. */
  def toBase64: String = bytes.toBase64UrlNoPad

object PagingState:
  /** Reads [[PagingState.toBase64]]; `None` when `text` is not URL-safe base64. */
  def fromBase64(text: String): Option[PagingState] =
    ByteVector.fromBase64(text, Bases.Alphabets.Base64UrlNoPad).map(PagingState(_))

/** One page of a result: its rows, where the next page starts (`None` on the last page), and how
  * the request for it ran.
  */
final case class Page[B](rows: List[B], next: Option[PagingState], info: ExecutionInfo)
