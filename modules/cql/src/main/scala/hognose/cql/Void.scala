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

import scodec.bits.ByteVector
import hognose.protocol.Value
import hognose.protocol.types.DataType

/** The argument of a statement without bind markers, like `Unit` but kept apart from it so that
  * `cql"..."` can leave it out of the argument types of the fragments it combines.
  */
sealed trait Void

case object Void extends Void:
  /** No columns: encodes to no values and decodes from no cells. */
  val codec: Codec[Void] = new Codec[Void]:
    def types: List[DataType] = Nil

    def encode(v: Void): Either[Encoder.Error, List[Value]] = Right(Nil)

    def decode(offset: Int, cells: List[Option[ByteVector]]): Either[Decoder.Error, Void] =
      cells match
        case Nil => Right(Void)
        case _   =>
          Left(Decoder.Error(offset, cells.size, s"expected no cells, got ${cells.size}"))

    override def decodeAt(
        row: IndexedSeq[Option[ByteVector]],
        offset: Int
    ): Either[Decoder.Error, Void] =
      Right(Void)
