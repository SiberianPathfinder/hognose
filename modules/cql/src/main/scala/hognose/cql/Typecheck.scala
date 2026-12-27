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

import hognose.protocol.message.ColumnSpec
import hognose.protocol.types.DataType

/** One position of a statement's bind markers or result columns, as the codec and the server see
  * it. `codec` is `None` when the codec has fewer positions than the server, `server` when it has
  * more.
  */
final case class TypeRow(index: Int, codec: Option[DataType], server: Option[ColumnSpec]):

  /** Both sides are present and [[Typecheck.compatible]]. */
  def matches: Boolean = codec.zip(server).exists { case (tpe, column) =>
    Typecheck.compatible(tpe, column.dataType)
  }

/** A statement's codecs disagree with the metadata the server returned when preparing it.
  *
  * The message names the statement and shows every bind marker and every column; for the statement
  * `SELECT id, name FROM users WHERE id = ?` with an encoder of `bigint` and a decoder of `int`:
  * {{{
  * Statement does not match the server's metadata: SELECT id, name FROM users WHERE id = ?
  * Parameters:
  * ✗ 0  id    codec bigint  server int
  * Columns:
  *   0  id    codec int     server int
  * ✗ 1  name  codec -       server text
  * }}}
  * Each row is the mark (`✗` for a row that does not [[TypeRow.matches match]], a space otherwise),
  * a space, the index, two spaces, the column name, two spaces, `codec `, the codec type, two
  * spaces, `server ` and the server type. Types are written with `DataType.cqlName`, a missing side
  * as `-`, a missing name as `-`. Names and codec types are padded with spaces to the widest name
  * and the widest codec type of both sections together, so the columns line up; nothing else is
  * padded and no line ends with a space. A section without rows is the single line `  none`. Lines
  * are separated by `\n`.
  */
final case class TypecheckException(
    statement: String,
    parameters: List[TypeRow],
    columns: List[TypeRow]
) extends CqlException:
  override def getMessage: String =
    val every     = parameters ++ columns
    val nameWidth = every.foldLeft(0)((width, row) => width.max(nameOf(row).length))
    val typeWidth = every.foldLeft(0)((width, row) => width.max(codecOf(row).length))

    def render(row: TypeRow): String =
      val mark   = if row.matches then " " else "✗"
      val name   = nameOf(row).padTo(nameWidth, ' ')
      val tpe    = codecOf(row).padTo(typeWidth, ' ')
      val server = row.server.fold("-")(column => DataType.cqlName(column.dataType))
      s"$mark ${row.index}  $name  codec $tpe  server $server"

    def section(title: String, rows: List[TypeRow]): List[String] =
      title :: (if rows.isEmpty then List("  none") else rows.map(render))

    val header = s"Statement does not match the server's metadata: $shown"
    (header :: section("Parameters:", parameters) ::: section("Columns:", columns)).mkString("\n")

  private def nameOf(row: TypeRow): String = row.server.fold("-")(_.name)

  private def codecOf(row: TypeRow): String = row.codec.fold("-")(DataType.cqlName)

object Typecheck:

  /** Whether a codec of type `codec` can read and write values of the server's type `server`:
    *   - equal types are compatible;
    *   - `list`, `set`, `map`, `tuple` and `vector` when their element types are compatible
    *     pairwise (the same number of tuple elements, the same vector dimension);
    *   - UDTs with the same keyspace and name when the codec's fields are, by name and with
    *     compatible types, the first fields of the server's; the server may have more fields;
    *   - nothing else: in particular `text` and `ascii`, `bigint` and `counter`, `uuid` and
    *     `timeuuid` are different types.
    */
  def compatible(codec: DataType, server: DataType): Boolean = (codec, server) match
    case (DataType.List(element), DataType.List(serverElement)) =>
      compatible(element, serverElement)
    case (DataType.Set(element), DataType.Set(serverElement)) =>
      compatible(element, serverElement)
    case (DataType.Map(key, value), DataType.Map(serverKey, serverValue)) =>
      compatible(key, serverKey) && compatible(value, serverValue)
    case (DataType.Tuple(elements), DataType.Tuple(serverElements)) =>
      elements.length == serverElements.length && elements.zip(serverElements).forall(compatible)
    case (DataType.Vector(element, dimension), DataType.Vector(serverElement, serverDimension)) =>
      dimension == serverDimension && compatible(element, serverElement)
    case (
          DataType.Udt(keyspace, name, fields),
          DataType.Udt(serverKeyspace, serverName, serverFields)
        ) =>
      keyspace == serverKeyspace && name == serverName && fields.length <= serverFields.length &&
      fields.zip(serverFields).forall { case ((field, tpe), (serverField, serverTpe)) =>
        field == serverField && compatible(tpe, serverTpe)
      }
    case _ => codec == server

  /** One row per position, `0 until max(codec.length, server.length)`. */
  def rows(codec: List[DataType], server: List[ColumnSpec]): List[TypeRow] =
    (0 until codec.length.max(server.length)).toList.map { index =>
      TypeRow(index, codec.lift(index), server.lift(index))
    }

  /** Compares the encoder's types with the bind markers and the decoder's types with the result
    * columns of a prepared statement. Fails with every row of both sides when any row does not
    * match.
    */
  def check(
      statement: String,
      encoder: List[DataType],
      variables: List[ColumnSpec],
      decoder: List[DataType],
      columns: List[ColumnSpec]
  ): Either[TypecheckException, Unit] =
    // runs for every execution, so the rows are built only for the error
    def fits(codec: List[DataType], server: List[ColumnSpec]): Boolean =
      codec.corresponds(server)((tpe, column) => compatible(tpe, column.dataType))
    if fits(encoder, variables) && fits(decoder, columns) then Right(())
    else Left(TypecheckException(statement, rows(encoder, variables), rows(decoder, columns)))
