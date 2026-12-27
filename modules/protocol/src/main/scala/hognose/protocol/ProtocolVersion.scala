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

/** A native protocol version this library speaks. The version is fixed per connection by the first
  * STARTUP; every codec whose layout differs between versions takes it explicitly.
  */
enum ProtocolVersion(val number: Int):
  /** native_protocol_v4.spec: Cassandra 2.2+, ScyllaDB, Amazon Keyspaces. */
  case V4 extends ProtocolVersion(4)

  /** native_protocol_v5.spec: Cassandra 4.0+. Adds checksummed outer framing after the handshake
    * and result metadata ids for prepared statements.
    */
  case V5 extends ProtocolVersion(5)

object ProtocolVersion:
  /** The version with this number, if supported. */
  def fromNumber(number: Int): Option[ProtocolVersion] = values.find(_.number == number)
