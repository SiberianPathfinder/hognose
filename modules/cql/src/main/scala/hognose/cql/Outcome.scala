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

import hognose.protocol.message.{ColumnSpec, SchemaChange}

/** What a statement run with [[Session.run]] returned, by the kind of its RESULT. */
enum Outcome:

  /** One page of rows: the columns as the server described them, and per row one cell per column,
    * `None` for null, decoded by the column's type (see [[CqlValue]]). `next` is where the next
    * page starts, `None` on the last page.
    */
  case Rows(
      columns: List[ColumnSpec],
      rows: Vector[Vector[Option[CqlValue]]],
      next: Option[PagingState],
      info: ExecutionInfo
  )

  /** A statement without a result: a write, a `TRUNCATE`... */
  case Done(info: ExecutionInfo)

  /** `USE`: the session's keyspace is now `keyspace`. */
  case KeyspaceSet(keyspace: String, info: ExecutionInfo)

  /** DDL: what changed in the schema. */
  case SchemaChanged(change: SchemaChange, info: ExecutionInfo)

  /** How the request ran, whatever the result. */
  def info: ExecutionInfo
