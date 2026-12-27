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

/** Body of a RESULT response (spec §4.2.5): `<kind:int>` then a kind-specific body. */
enum ResultBody:
  /** kind 0x0001: empty. */
  case Void

  /** kind 0x0002: `<metadata><rows_count:int>`, then `rows_count × metadata.columnCount` `[bytes]`
    * cells in row-major order. Cells stay undecoded; `None` is a null cell.
    */
  case Rows(metadata: RowsMetadata, rows: Vector[Vector[Option[ByteVector]]])

  /** kind 0x0003: `<keyspace:string>` */
  case SetKeyspace(keyspace: String)

  /** kind 0x0004. v4: `<id:short bytes><metadata><result_metadata>`. v5:
    * `<id:short bytes><result_metadata_id:short bytes><metadata><result_metadata>`.
    *
    * @param resultMetadataId
    *   v5 only, and required there: pass it back in EXECUTE. Encoding fails when it is defined in
    *   v4 or missing in v5.
    */
  case Prepared(
      id: ByteVector,
      resultMetadataId: Option[ByteVector],
      metadata: PreparedMetadata,
      resultMetadata: RowsMetadata
  )

  /** kind 0x0005: see [[SchemaChange]]. */
  case SchemaChanged(change: SchemaChange)

object ResultBody:
  /** Rows are decoded iteratively (see `Wire.decodeN`), never by recursion, so a result with many
    * rows cannot overflow the stack. Encoding Rows fails when a row's length differs from
    * `metadata.columnCount`.
    *
    * Before any row is decoded, `rows_count` is checked against the remaining input: every cell
    * takes at least 4 bytes, so a count that cannot fit fails at once instead of allocating. With
    * `columnCount` 0 a row takes no bytes at all, so any non-zero `rows_count` is rejected.
    */
  def codec(version: ProtocolVersion): Codec[ResultBody] = new Codec[ResultBody]:
    def sizeBound: SizeBound = SizeBound.atLeast(32L)

    def encode(result: ResultBody): Attempt[BitVector] = result match
      case ResultBody.Void                  => Notation.int.encode(VoidKind)
      case ResultBody.Rows(metadata, rows)  => encodeRows(version, metadata, rows)
      case ResultBody.SetKeyspace(keyspace) =>
        Wire.concat(Notation.int.encode(SetKeyspaceKind), Notation.string.encode(keyspace))
      case ResultBody.Prepared(id, resultMetadataId, metadata, resultMetadata) =>
        Wire.concat(
          Notation.int.encode(PreparedKind),
          Notation.shortBytes.encode(id),
          preparedResultMetadataId(version).encode(resultMetadataId),
          PreparedMetadata.codec(version).encode(metadata),
          RowsMetadata.codec(version).encode(resultMetadata)
        )
      case ResultBody.SchemaChanged(change) =>
        Wire.concat(Notation.int.encode(SchemaChangedKind), SchemaChange.codec.encode(change))

    def decode(bits: BitVector): Attempt[DecodeResult[ResultBody]] =
      Notation.int.decode(bits).flatMap { case DecodeResult(kind, rest) =>
        kind match
          case VoidKind        => Attempt.successful(DecodeResult(ResultBody.Void, rest))
          case RowsKind        => decodeRows(version, rest)
          case SetKeyspaceKind => Notation.string.decode(rest).map(_.map(ResultBody.SetKeyspace(_)))
          case PreparedKind    => decodePrepared(version, rest)
          case SchemaChangedKind =>
            SchemaChange.codec.decode(rest).map(_.map(ResultBody.SchemaChanged(_)))
          case other => Attempt.failure(Err(s"unknown result kind $other"))
      }

  private val VoidKind: Int          = 0x0001
  private val RowsKind: Int          = 0x0002
  private val SetKeyspaceKind: Int   = 0x0003
  private val PreparedKind: Int      = 0x0004
  private val SchemaChangedKind: Int = 0x0005

  /** The result metadata id of a Prepared result: `[short bytes]` in v5 (required there), absent in
    * v4.
    */
  private def preparedResultMetadataId(version: ProtocolVersion): Codec[Option[ByteVector]] =
    Wire.v5Required(version, "PREPARED result metadata id", Notation.shortBytes)

  /** `<kind><metadata><rows_count>` followed by the cells of every row. */
  private def encodeRows(
      version: ProtocolVersion,
      metadata: RowsMetadata,
      rows: Vector[Vector[Option[ByteVector]]]
  ): Attempt[BitVector] =
    if metadata.columnCount == 0 && rows.nonEmpty then
      // The decoder rejects this too: rows without columns take no bytes, so they cannot be counted.
      Attempt.failure(
        Err(s"${rows.size} rows with 0 columns cannot be encoded: rows_count must be 0")
      )
    else encodeRowCells(version, metadata, rows)

  private def encodeRowCells(
      version: ProtocolVersion,
      metadata: RowsMetadata,
      rows: Vector[Vector[Option[ByteVector]]]
  ): Attempt[BitVector] =
    val bad = rows.indexWhere(_.size != metadata.columnCount)
    if bad >= 0 then
      Attempt.failure(
        Err(
          s"row $bad has ${rows(bad).size} cells but the metadata has ${metadata.columnCount} columns"
        )
      )
    else
      Wire.concat(
        Notation.int.encode(RowsKind),
        RowsMetadata.codec(version).encode(metadata),
        Wire.count("rows").encode(rows.size),
        Wire.concatAll(rows.flatten.toList.map(cell => Notation.bytes.encode(cell)))
      )

  private def decodeRows(
      version: ProtocolVersion,
      bits: BitVector
  ): Attempt[DecodeResult[ResultBody]] =
    for
      metadata <- RowsMetadata.codec(version).decode(bits)
      count    <- Wire.count("rows").decode(metadata.remainder)
      _        <- checkRowsCount(metadata.value.columnCount, count.value, count.remainder.size)
      rows     <- decodeCells(count.value, metadata.value.columnCount, count.remainder)
    yield DecodeResult(ResultBody.Rows(metadata.value, rows.value), rows.remainder)

  /** Fails when `rowsCount` rows of `columnCount` cells cannot fit in `remainingBits`. A cell is at
    * least a 4-byte `[bytes]` length, and a row with no columns takes no bytes, so this check runs
    * before any row is read and a hostile count cannot drive a long loop.
    */
  private def checkRowsCount(
      columnCount: Int,
      rowsCount: Int,
      remainingBits: Long
  ): Attempt[Unit] =
    if columnCount == 0 && rowsCount > 0 then
      Attempt.failure(
        Err(
          s"rows_count $rowsCount with 0 columns is invalid: rows without columns take no bytes, so rows_count must be 0"
        )
      )
    else
      // cells * 4 bytes > remainingBytes  <=>  cells > remainingBytes / 4 (cells is an integer).
      // Compared this way, the product cannot overflow a Long.
      val cells          = rowsCount.toLong * columnCount
      val remainingBytes = remainingBits / 8
      if cells > remainingBytes / 4 then
        Attempt.failure(
          Err(
            s"rows_count $rowsCount with $columnCount columns needs $cells cells of at least 4 bytes each, but only $remainingBytes bytes remain"
          )
        )
      else Attempt.successful(())

  /** One row of `width` `[bytes]` cells. */
  private def row(width: Int)(bits: BitVector): Attempt[DecodeResult[Vector[Option[ByteVector]]]] =
    Wire.decodeN(width, bits)(cell => Notation.bytes.decode(cell))

  /** `count` rows of `width` `[bytes]` cells, as [[row]] reads them, but straight from one byte
    * array: the input, copied once when it is not a single array already (a body reassembled from
    * segments is not), and each cell a view of it. Going through the `[bytes]` codec instead costs
    * several bit vectors and results per cell. A negative length is a null cell.
    */
  private def decodeCells(
      count: Int,
      width: Int,
      bits: BitVector
  ): Attempt[DecodeResult[Vector[Vector[Option[ByteVector]]]]] =
    if bits.size % 8 != 0 then Wire.decodeN(count, bits)(row(width))
    else
      val input = bits.bytes.toArrayUnsafe
      val cells = count.toLong * width
      val rows  = Vector.newBuilder[Vector[Option[ByteVector]]]
      rows.sizeHint(count)
      val current                = Vector.newBuilder[Option[ByteVector]]
      def lengthAt(at: Int): Int =
        ((input(at) & 0xff) << 24) | ((input(at + 1) & 0xff) << 16) |
          ((input(at + 2) & 0xff) << 8) | (input(at + 3) & 0xff)
      def where(cell: Long): String = s"row ${cell / width}, column ${cell % width}"
      def add(cell: Long, value: Option[ByteVector]): Unit =
        current += value
        if cell % width == width - 1 then
          rows += current.result()
          current.clear()
      @annotation.tailrec
      def loop(cell: Long, at: Int): Attempt[DecodeResult[Vector[Vector[Option[ByteVector]]]]] =
        if cell == cells then Attempt.successful(DecodeResult(rows.result(), bits.drop(at * 8L)))
        else if input.length - at < 4 then
          Attempt.failure(
            Err(s"${where(cell)}: [bytes] length needs 4 bytes, ${input.length - at} remain")
          )
        else
          val n     = lengthAt(at)
          val start = at + 4
          if n < 0 then
            add(cell, None)
            loop(cell + 1, start)
          else if n > input.length - start then
            Attempt.failure(
              Err(s"${where(cell)}: [bytes] of $n bytes, but ${input.length - start} remain")
            )
          else
            add(cell, Some(ByteVector.view(input, start, n)))
            loop(cell + 1, start + n)
      loop(0L, 0)

  private def decodePrepared(
      version: ProtocolVersion,
      bits: BitVector
  ): Attempt[DecodeResult[ResultBody]] =
    for
      id             <- Notation.shortBytes.decode(bits)
      resultId       <- preparedResultMetadataId(version).decode(id.remainder)
      metadata       <- PreparedMetadata.codec(version).decode(resultId.remainder)
      resultMetadata <- RowsMetadata.codec(version).decode(metadata.remainder)
    yield DecodeResult(
      ResultBody.Prepared(id.value, resultId.value, metadata.value, resultMetadata.value),
      resultMetadata.remainder
    )
