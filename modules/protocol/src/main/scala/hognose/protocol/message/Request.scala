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

import scodec.{Attempt, Err}
import scodec.bits.ByteVector
import hognose.protocol.{Consistency, Value}
import hognose.protocol.frame.Opcode

/** Messages sent by the client (spec §4.1). */
enum Request(val opcode: Opcode):
  /** Opens the connection. `options` must contain `CQL_VERSION`; may contain `COMPRESSION`. */
  case Startup(options: Map[String, String]) extends Request(Opcode.Startup)

  /** Answers an AUTHENTICATE or AUTH_CHALLENGE with a SASL token. */
  case AuthResponse(token: Option[ByteVector]) extends Request(Opcode.AuthResponse)

  /** Asks which STARTUP options the server supports. Empty body. */
  case Options extends Request(Opcode.Options)

  /** `<query:long string><query_parameters>` */
  case Query(query: String, parameters: QueryParameters) extends Request(Opcode.Query)

  /** v4: `<query:long string>`. v5: `<query:long string><flags:int>[<keyspace:string>]`, where flag
    * 0x01 is set when `keyspace` is defined.
    *
    * @param keyspace
    *   v5 only: the keyspace to prepare the query in, instead of the connection's. Encoding it in
    *   v4 fails.
    */
  case Prepare(query: String, keyspace: Option[String] = None) extends Request(Opcode.Prepare)

  /** v4: `<id:short bytes><query_parameters>`. v5:
    * `<id:short bytes><result_metadata_id:short bytes><query_parameters>`.
    *
    * @param resultMetadataId
    *   the id of the result metadata the client decodes rows with, from the Prepared result or the
    *   latest Rows with Metadata_changed. Required in v5, absent in v4: encoding fails otherwise.
    */
  case Execute(id: ByteVector, resultMetadataId: Option[ByteVector], parameters: QueryParameters)
      extends Request(Opcode.Execute)

  /** `<type:byte><n:short><query_1>...<query_n><consistency><flags>[<serial_consistency>][<timestamp>][<keyspace>][<now_in_seconds>]`
    *
    * Flags are a `[byte]` in v4 and an `[int]` in v5. They are derived from the fields: 0x10
    * (serial consistency), 0x20 (default timestamp), and in v5 only 0x80 (keyspace) and 0x100 (now
    * in seconds). Encoding `keyspace` or `nowInSeconds` in v4 fails. The names-for-values flag 0x40
    * is never sent (it does not work, CASSANDRA-10246) and is rejected on decode, as are the lower
    * 4 bits, which must be 0, and any undefined bit.
    */
  case Batch(
      batchType: BatchType,
      queries: List[BatchQuery],
      consistency: Consistency,
      serialConsistency: Option[Consistency] = None,
      defaultTimestamp: Option[Long] = None,
      keyspace: Option[String] = None,
      nowInSeconds: Option[Int] = None
  ) extends Request(Opcode.Batch)

  /** Subscribes this connection to server events. `<types:string list>` */
  case Register(events: List[EventType]) extends Request(Opcode.Register)

object Request:
  /** STARTUP options for CQL 3.0.0 without compression. */
  val DefaultStartupOptions: Map[String, String] = Map("CQL_VERSION" -> "3.0.0")

  /** SASL PLAIN token for `PasswordAuthenticator`: `\u0000username\u0000password` in UTF-8. Fails
    * when either string cannot be encoded as UTF-8 (e.g. it contains a lone surrogate).
    */
  def plainAuth(username: String, password: String): Attempt[AuthResponse] =
    for
      user <- utf8Credential("username", username)
      pass <- utf8Credential("password", password)
    yield AuthResponse(Some(ByteVector.fromByte(0) ++ user ++ ByteVector.fromByte(0) ++ pass))

  /** UTF-8 bytes of one credential, or a failure naming it when it cannot be encoded. */
  private def utf8Credential(what: String, text: String): Attempt[ByteVector] =
    ByteVector.encodeUtf8(text) match
      case Right(bytes) => Attempt.successful(bytes)
      case Left(cause)  =>
        Attempt.failure(Err(s"SASL PLAIN $what is not valid UTF-8: ${cause.getMessage}"))

/** `<type:byte>` of a BATCH. */
enum BatchType(val code: Int):
  case Logged   extends BatchType(0)
  case Unlogged extends BatchType(1)
  case Counter  extends BatchType(2)

/** One statement of a BATCH: `<kind:byte><string_or_id><n:short><value_1>...<value_n>`. */
final case class BatchQuery(statement: BatchStatement, values: List[Value])

enum BatchStatement:
  /** kind 0: `<query:long string>` */
  case Text(query: String)

  /** kind 1: `<id:short bytes>` */
  case Prepared(id: ByteVector)

/** Event types for REGISTER and EVENT, written as their names, e.g. `SCHEMA_CHANGE`. */
enum EventType(val name: String):
  case TopologyChange extends EventType("TOPOLOGY_CHANGE")
  case StatusChange   extends EventType("STATUS_CHANGE")
  case SchemaChange   extends EventType("SCHEMA_CHANGE")
