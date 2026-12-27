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

import hognose.core.WireText

/** A statement could not be run or its result could not be read on the client side: the codecs do
  * not fit the statement or the data. Errors the server reports are
  * [[hognose.core.CassandraError]]; broken connections are [[hognose.core.ConnectionException]]s.
  */
abstract class CqlException extends RuntimeException:
  /** The CQL text of the statement. */
  def statement: String

  /** [[statement]] without passwords, for messages. */
  private[cql] def shown: String = WireText.withoutPasswords(statement)

/** The argument could not be encoded. The message is
  * `"Cannot encode bind marker <offset> of: <statement>\n  <error message>"`.
  */
final case class EncodeException(statement: String, error: Encoder.Error) extends CqlException:
  override def getMessage: String =
    s"Cannot encode bind marker ${error.offset} of: $shown\n  ${error.message}"

/** Row `row` of the result (counted from 0 across all pages) could not be decoded. The message is
  * `"Cannot decode row <row>, columns <offset> to <offset + length - 1> of: <statement>\n  <error message>"`.
  */
final case class DecodeException(statement: String, row: Int, error: Decoder.Error)
    extends CqlException:
  override def getMessage: String =
    val last = error.offset + error.length - 1
    s"Cannot decode row $row, columns ${error.offset} to $last of: $shown\n  ${error.message}"

/** `option` got more than one row, or `unique` got none or more than one. `expected` is
  * `"at most one row"` or `"exactly one row"`; `actual` counts the rows up to the second. The
  * message is `"Expected <expected>, got <actual> of: <statement>"`.
  */
final case class UnexpectedRowCount(statement: String, expected: String, actual: Int)
    extends CqlException:
  override def getMessage: String =
    s"Expected $expected, got $actual of: $shown"

/** The server answered with a kind of result the statement cannot have, e.g. no rows for a query.
  * `result` names it (`"Void"`, `"SetKeyspace"`, `"SchemaChanged"`, `"Prepared"`, `"Rows"`). The
  * message is `"Unexpected <result> result of: <statement>"`.
  */
final case class UnexpectedResult(statement: String, result: String) extends CqlException:
  override def getMessage: String =
    s"Unexpected $result result of: $shown"

/** A node forgot a statement prepared in keyspace `prepared`, and preparing it again on protocol v4
  * would run it in `current`, the keyspace the session has switched to since. Prepare it again
  * through the session, or qualify its table names. The message is `"Prepared in keyspace
  * <prepared>, but the session is now in <current>: <statement>"`, with `none` for no keyspace.
  */
final case class KeyspaceChanged(
    statement: String,
    prepared: Option[String],
    current: Option[String]
) extends CqlException:
  override def getMessage: String =
    s"Prepared in keyspace ${prepared.getOrElse("none")}, " +
      s"but the session is now in ${current.getOrElse("none")}: $shown"
