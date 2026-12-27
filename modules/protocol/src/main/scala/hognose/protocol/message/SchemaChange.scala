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
import scodec.bits.BitVector
import hognose.protocol.notation.Notation

/** A schema change, in a RESULT (kind 0x0005) or a SCHEMA_CHANGE event (spec §4.2.6):
  * `<change_type:string><target:string><options>`, where the options depend on the target.
  */
final case class SchemaChange(changeType: ChangeType, target: SchemaTarget)

object SchemaChange:
  /** Unknown change types or targets are a decoding error. */
  val codec: Codec[SchemaChange] = new Codec[SchemaChange]:
    def sizeBound: SizeBound = SizeBound.atLeast(48L)

    def encode(change: SchemaChange): Attempt[BitVector] =
      Wire.concat(
        changeTypeCodec.encode(change.changeType),
        Notation.string.encode(targetName(change.target)),
        encodeOptions(change.target)
      )

    def decode(bits: BitVector): Attempt[DecodeResult[SchemaChange]] =
      for
        changeType <- changeTypeCodec.decode(bits)
        name       <- Notation.string.decode(changeType.remainder)
        target     <- decodeTarget(name.value, name.remainder)
      yield DecodeResult(SchemaChange(changeType.value, target.value), target.remainder)

  private val changeTypeCodec: Codec[ChangeType] = Notation.string.exmap(
    name =>
      Attempt.fromOption(
        ChangeType.values.find(_.name == name),
        Err(s"unknown schema change type $name")
      ),
    changeType => Attempt.successful(changeType.name)
  )

  /** The upper-case target name written before the target options. */
  private def targetName(target: SchemaTarget): String = target match
    case SchemaTarget.Keyspace(_)        => "KEYSPACE"
    case SchemaTarget.Table(_, _)        => "TABLE"
    case SchemaTarget.Type(_, _)         => "TYPE"
    case SchemaTarget.Function(_, _, _)  => "FUNCTION"
    case SchemaTarget.Aggregate(_, _, _) => "AGGREGATE"

  private def encodeOptions(target: SchemaTarget): Attempt[BitVector] = target match
    case SchemaTarget.Keyspace(keyspace)                 => Notation.string.encode(keyspace)
    case SchemaTarget.Table(keyspace, table)             => twoNames(keyspace, table)
    case SchemaTarget.Type(keyspace, name)               => twoNames(keyspace, name)
    case SchemaTarget.Function(keyspace, name, argTypes) =>
      withArgTypes(keyspace, name, argTypes)
    case SchemaTarget.Aggregate(keyspace, name, argTypes) =>
      withArgTypes(keyspace, name, argTypes)

  private def twoNames(first: String, second: String): Attempt[BitVector] =
    Wire.concat(Notation.string.encode(first), Notation.string.encode(second))

  private def withArgTypes(
      keyspace: String,
      name: String,
      argTypes: List[String]
  ): Attempt[BitVector] =
    Wire.concat(
      Notation.string.encode(keyspace),
      Notation.string.encode(name),
      Notation.stringList.encode(argTypes)
    )

  /** Reads the target options that `name` selects. */
  private def decodeTarget(name: String, bits: BitVector): Attempt[DecodeResult[SchemaTarget]] =
    name match
      case "KEYSPACE" => Notation.string.decode(bits).map(_.map(SchemaTarget.Keyspace(_)))
      case "TABLE"    =>
        decodeTwo(bits).map(_.map { case (keyspace, table) =>
          SchemaTarget.Table(keyspace, table)
        })
      case "TYPE" =>
        decodeTwo(bits).map(_.map { case (keyspace, typeName) =>
          SchemaTarget.Type(keyspace, typeName)
        })
      case "FUNCTION" =>
        decodeWithArgTypes(bits).map(_.map { case (keyspace, function, argTypes) =>
          SchemaTarget.Function(keyspace, function, argTypes)
        })
      case "AGGREGATE" =>
        decodeWithArgTypes(bits).map(_.map { case (keyspace, aggregate, argTypes) =>
          SchemaTarget.Aggregate(keyspace, aggregate, argTypes)
        })
      case other => Attempt.failure(Err(s"unknown schema change target $other"))

  private def decodeTwo(bits: BitVector): Attempt[DecodeResult[(String, String)]] =
    for
      first  <- Notation.string.decode(bits)
      second <- Notation.string.decode(first.remainder)
    yield DecodeResult((first.value, second.value), second.remainder)

  private def decodeWithArgTypes(
      bits: BitVector
  ): Attempt[DecodeResult[(String, String, List[String])]] =
    for
      keyspace <- Notation.string.decode(bits)
      name     <- Notation.string.decode(keyspace.remainder)
      argTypes <- Notation.stringList.decode(name.remainder)
    yield DecodeResult((keyspace.value, name.value, argTypes.value), argTypes.remainder)

/** `CREATED`, `UPDATED` or `DROPPED`. */
enum ChangeType(val name: String):
  case Created extends ChangeType("CREATED")
  case Updated extends ChangeType("UPDATED")
  case Dropped extends ChangeType("DROPPED")

enum SchemaTarget:
  /** `KEYSPACE`: `<keyspace:string>` */
  case Keyspace(keyspace: String)

  /** `TABLE`: `<keyspace:string><table:string>` */
  case Table(keyspace: String, table: String)

  /** `TYPE`: `<keyspace:string><type:string>` */
  case Type(keyspace: String, name: String)

  /** `FUNCTION`: `<keyspace:string><name:string><arg_types:string list>` */
  case Function(keyspace: String, name: String, argTypes: List[String])

  /** `AGGREGATE`: `<keyspace:string><name:string><arg_types:string list>` */
  case Aggregate(keyspace: String, name: String, argTypes: List[String])
