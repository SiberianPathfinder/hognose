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

import scodec.{Attempt, Codec, DecodeResult, Err, SizeBound}
import scodec.bits.{BitVector, ByteVector}
import hognose.protocol.ProtocolVersion
import hognose.protocol.notation.Notation
import hognose.protocol.types.DataType

/** One result or bind-marker column (spec §4.2.5.2 `<col_spec_i>`). */
final case class ColumnSpec(keyspace: String, table: String, name: String, dataType: DataType)

/** Metadata of a Rows result, and the result metadata of a Prepared result (spec §4.2.5.2).
  *
  * On the wire, columns that all come from one table share a single `<global_table_spec>`; this
  * model always keeps keyspace and table per column, and the encoder picks the compact form when it
  * can.
  *
  * @param columnCount
  *   number of columns in each row; present even when `columns` is not.
  * @param pagingState
  *   set when more pages follow (Has_more_pages); pass it back to fetch the next page.
  * @param columns
  *   `None` when the server omitted the column specs (No_metadata), e.g. for EXECUTE with
  *   skip_metadata. When defined, its size must equal `columnCount`.
  * @param newMetadataId
  *   v5 only (Metadata_changed, 0x0008): the result metadata changed since the statement was
  *   prepared; `columns` then holds the new metadata, and this id replaces the one sent in later
  *   EXECUTEs. Requires `columns` to be defined: Metadata_changed and No_metadata exclude each
  *   other.
  */
final case class RowsMetadata(
    columnCount: Int,
    pagingState: Option[ByteVector],
    columns: Option[List[ColumnSpec]],
    newMetadataId: Option[ByteVector] = None
)

object RowsMetadata:
  /** No columns and no metadata, as in the result metadata of a prepared non-SELECT statement. */
  val empty: RowsMetadata = RowsMetadata(0, None, None)

  private val GlobalTablesSpec = 0x0001
  private val HasMorePages     = 0x0002
  private val NoMetadata       = 0x0004
  private val MetadataChanged  = 0x0008
  private val KnownV4          = 0x0007
  private val KnownV5          = 0x000f

  private val pagingState: Codec[ByteVector] = Wire.nonNullBytes("paging state")

  /** `<flags:int><columns_count:int>[<paging_state>][<new_metadata_id>][<global_table_spec>?<col_spec_i>...]`
    *
    * `<new_metadata_id>` is a `[short bytes]` present only with Metadata_changed, which exists only
    * in v5. Encoding fails when `newMetadataId` is defined in v4, or defined while `columns` is
    * `None`; decoding fails on Metadata_changed in v4 or together with No_metadata.
    */
  def codec(version: ProtocolVersion): Codec[RowsMetadata] = new Codec[RowsMetadata]:
    private val known: Int = version match
      case ProtocolVersion.V4 => KnownV4
      case ProtocolVersion.V5 => KnownV5

    def sizeBound: SizeBound = SizeBound.atLeast(64L)

    def encode(m: RowsMetadata): Attempt[BitVector] =
      m.columns match
        case Some(cols) if cols.size != m.columnCount =>
          Attempt.failure(
            Err(
              s"rows metadata has ${cols.size} column specs but a column count of ${m.columnCount}"
            )
          )
        case _ =>
          val (global, specs) = m.columns.fold((false, Attempt.successful(BitVector.empty)))(
            ColumnSpecs.encode(version, _)
          )
          val flags = Wire.when(global, GlobalTablesSpec) |
            Wire.when(m.pagingState.isDefined, HasMorePages) |
            Wire.when(m.columns.isEmpty, NoMetadata) |
            Wire.when(m.newMetadataId.isDefined, MetadataChanged)
          for
            _ <- Wire.requireV5(
              version,
              "new_metadata_id in rows metadata",
              m.newMetadataId.isDefined
            )
            _ <-
              if m.newMetadataId.isDefined && m.columns.isEmpty then
                Attempt.failure(
                  Err(
                    "rows metadata with a new_metadata_id must have columns: Metadata_changed excludes No_metadata"
                  )
                )
              else Attempt.successful(())
            bits <- Wire.concat(
              Notation.int.encode(flags),
              Wire.count("column").encode(m.columnCount),
              Wire.optional(m.pagingState, pagingState),
              Wire.optional(m.newMetadataId, Notation.shortBytes),
              specs
            )
          yield bits

    def decode(bits: BitVector): Attempt[DecodeResult[RowsMetadata]] =
      for
        flags <- Notation.int.decode(bits)
        _     <- Wire.checkFlags(flags.value, known, "rows metadata")
        _     <-
          if (flags.value & MetadataChanged) != 0 && (flags.value & NoMetadata) != 0 then
            Attempt.failure(
              Err("rows metadata sets both Metadata_changed (0x0008) and No_metadata (0x0004)")
            )
          else Attempt.successful(())
        count <- Wire.count("column").decode(flags.remainder)
        state <- Wire.optionalWhen((flags.value & HasMorePages) != 0, pagingState, count.remainder)
        newId <- Wire.optionalWhen(
          (flags.value & MetadataChanged) != 0,
          Notation.shortBytes,
          state.remainder
        )
        columns <-
          if (flags.value & NoMetadata) != 0 then
            Attempt.successful(DecodeResult(None, newId.remainder))
          else
            ColumnSpecs
              .decode(version, (flags.value & GlobalTablesSpec) != 0, count.value, newId.remainder)
              .map(_.map(Some(_)))
      yield DecodeResult(
        RowsMetadata(count.value, state.value, columns.value, newId.value),
        columns.remainder
      )

/** Bind-marker metadata of a Prepared result (spec §4.2.5.4).
  *
  * @param partitionKeyIndices
  *   for each partition key column, in partition key order, the index of the bind marker that
  *   provides it; empty when some partition key column is not bound by a plain marker. Used for
  *   token-aware routing.
  */
final case class PreparedMetadata(partitionKeyIndices: List[Int], columns: List[ColumnSpec])

object PreparedMetadata:
  private val GlobalTablesSpec = 0x0001

  /** `<flags:int><columns_count:int><pk_count:int>[<pk_index_i:short>...][<global_table_spec>?<col_spec_i>...]`,
    * the same in v4 and v5 except for the column types (see `DataType.codec`).
    */
  def codec(version: ProtocolVersion): Codec[PreparedMetadata] = new Codec[PreparedMetadata]:
    def sizeBound: SizeBound = SizeBound.atLeast(96L)

    def encode(m: PreparedMetadata): Attempt[BitVector] =
      val (global, specs) = ColumnSpecs.encode(version, m.columns)
      Wire.concat(
        Notation.int.encode(Wire.when(global, GlobalTablesSpec)),
        Notation.int.encode(m.columns.size),
        Notation.int.encode(m.partitionKeyIndices.size),
        Wire.concatAll(m.partitionKeyIndices.map(Notation.short.encode)),
        specs
      )

    def decode(bits: BitVector): Attempt[DecodeResult[PreparedMetadata]] =
      for
        flags   <- Notation.int.decode(bits)
        _       <- Wire.checkFlags(flags.value, GlobalTablesSpec, "prepared metadata")
        count   <- Wire.count("column").decode(flags.remainder)
        pkCount <- Wire.count("partition key").decode(count.remainder)
        indices <- Wire.decodeN(pkCount.value, pkCount.remainder)(Notation.short.decode)
        columns <- ColumnSpecs.decode(
          version,
          (flags.value & GlobalTablesSpec) != 0,
          count.value,
          indices.remainder
        )
      yield DecodeResult(PreparedMetadata(indices.value.toList, columns.value), columns.remainder)

/** Column spec lists with or without a shared `<global_table_spec>`. */
private object ColumnSpecs:

  /** Uses the global form when there is at least one column and all share keyspace and table.
    * Returns whether the global form was chosen, and the bytes.
    */
  def encode(version: ProtocolVersion, columns: List[ColumnSpec]): (Boolean, Attempt[BitVector]) =
    val dataType = DataType.codec(version)
    columns match
      case first :: _
          if columns.forall(c => c.keyspace == first.keyspace && c.table == first.table) =>
        val specs =
          columns.map(c => Wire.concat(Notation.string.encode(c.name), dataType.encode(c.dataType)))
        (
          true,
          Wire.concat(
            Notation.string.encode(first.keyspace),
            Notation.string.encode(first.table),
            Wire.concatAll(specs)
          )
        )
      case _ =>
        val specs = columns.map { c =>
          Wire.concat(
            Notation.string.encode(c.keyspace),
            Notation.string.encode(c.table),
            Notation.string.encode(c.name),
            dataType.encode(c.dataType)
          )
        }
        (false, Wire.concatAll(specs))

  def decode(
      version: ProtocolVersion,
      global: Boolean,
      count: Int,
      bits: BitVector
  ): Attempt[DecodeResult[List[ColumnSpec]]] =
    val dataType = DataType.codec(version)
    val decoded  =
      if global then
        for
          keyspace <- Notation.string.decode(bits)
          table    <- Notation.string.decode(keyspace.remainder)
          columns  <- Wire.decodeN(count, table.remainder) { rest =>
            for
              name    <- Notation.string.decode(rest)
              decoded <- dataType.decode(name.remainder)
            yield decoded.map(ColumnSpec(keyspace.value, table.value, name.value, _))
          }
        yield columns
      else
        Wire.decodeN(count, bits) { rest =>
          for
            keyspace <- Notation.string.decode(rest)
            table    <- Notation.string.decode(keyspace.remainder)
            name     <- Notation.string.decode(table.remainder)
            decoded  <- dataType.decode(name.remainder)
          yield decoded.map(ColumnSpec(keyspace.value, table.value, name.value, _))
        }
    decoded.map(_.map(_.toList))
