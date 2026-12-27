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

package hognose.protocol.types

import scala.annotation.tailrec
import scodec.{Attempt, Codec, DecodeResult, Err, SizeBound}
import scodec.bits.{BitVector, ByteVector}
import hognose.protocol.ProtocolVersion
import hognose.protocol.notation.Notation

/** A column type as described by the `[option]` notation in result metadata (spec §4.2.5.2).
  *
  * Two types have no `[option]` id of their own in some versions and travel as `Custom` with a
  * server-side marshal class name; [[DataType.codec]] maps them to their own cases in both
  * directions, so callers never see the difference:
  *   - [[DataType.Duration]]: id 0x0015 in v5, `Custom(DataType.DurationClass)` in v4.
  *   - [[Vector]] (Cassandra 5.0): always
  *     `Custom("org.apache.cassandra.db.marshal.VectorType(<element class> , <dimension>)")`.
  */
enum DataType:
  /** A server-side type with no `[option]` id, by its marshal class name. Never holds a name that
    * [[DataType.fromClassName]] maps to `Duration` or `Vector`: those have their own cases.
    */
  case Custom(className: String)
  case Ascii
  case Bigint
  case Blob
  case Boolean
  case Counter
  case Decimal
  case Double
  case Float
  case Int
  case Timestamp
  case Uuid
  case Varchar
  case Varint
  case Timeuuid
  case Inet
  case Date
  case Time
  case Smallint
  case Tinyint

  /** `duration`: months, days and nanoseconds, see [[CqlDuration]]. */
  case Duration
  case List(element: DataType)
  case Map(key: DataType, value: DataType)
  case Set(element: DataType)
  case Udt(keyspace: String, name: String, fields: scala.List[(String, DataType)])
  case Tuple(elements: scala.List[DataType])

  /** `vector<element, dimension>` (Cassandra 5.0), `dimension` > 0. See [[CqlCodecs.vector]]. */
  case Vector(element: DataType, dimension: scala.Int)

object DataType:
  /** Server-side class name of the `duration` type, which v4 sends as a custom type. */
  val DurationClass: String = "org.apache.cassandra.db.marshal.DurationType"

  /** Server-side class name of the `vector` type, without its parameters. */
  val VectorClass: String = "org.apache.cassandra.db.marshal.VectorType"

  /** `text` is an alias of `varchar` on the wire. */
  val Text: DataType = Varchar

  /** Deeper nesting is rejected while decoding, so hostile input cannot overflow the stack. The
    * same limit applies to marshal class names parsed by [[fromClassName]].
    */
  val MaxDepth: scala.Int = 64

  /** Parses a server-side marshal class name (Cassandra's `AbstractType.toString`) into a type.
    *
    * Grammar: a class name, optionally followed by parameters in parentheses. Class names may be
    * fully qualified (`org.apache.cassandra.db.marshal.Int32Type`) or short (`Int32Type`). Blanks
    * (space, tab, newline) around parameters and commas are ignored.
    *   - Simple types: `AsciiType`, `LongType` (bigint), `BytesType` (blob), `BooleanType`,
    *     `CounterColumnType`, `DecimalType`, `DoubleType`, `FloatType`, `Int32Type`,
    *     `TimestampType`, `UUIDType`, `UTF8Type` (varchar), `IntegerType` (varint), `TimeUUIDType`,
    *     `InetAddressType`, `SimpleDateType` (date), `TimeType`, `ShortType` (smallint), `ByteType`
    *     (tinyint), `DurationType`.
    *   - `ListType(t)`, `SetType(t)`, `MapType(k,v)`, `TupleType(t1,...,tn)`.
    *   - `UserType(keyspace,hexName,hexField1:t1,...,hexFieldN:tN)`: the type and field names are
    *     hex-encoded UTF-8; the keyspace is not.
    *   - `VectorType(t , n)` with n > 0.
    *   - `FrozenType(t)` and `ReversedType(t)` are transparent wrappers: they parse as `t`.
    *
    * Returns `None` for anything else (unknown classes, malformed parameters, a non-positive vector
    * dimension, nesting deeper than [[MaxDepth]]). Unknown classes nested inside a known type parse
    * as [[Custom]] with their full text, parameters included, so `VectorType(com.example.Foo , 2)`
    * is `Vector(Custom("com.example.Foo"), 2)`; only the top level must be known.
    */
  def fromClassName(className: String): Option[DataType] =
    parseType(className, 0, 0).flatMap {
      case (Custom(_), _)                                               => None
      case (tpe, end) if skipBlanks(className, end) == className.length => Some(tpe)
      case _                                                            => None
    }

  /** The marshal class name Cassandra would write for `dataType`, fully qualified, in the format
    * [[fromClassName]] parses: no blanks, except `" , "` before a vector dimension as Cassandra
    * writes it; never `FrozenType`. `Custom(name)` gives `name` unchanged.
    */
  def className(dataType: DataType): String = dataType match
    case Custom(name)    => name
    case List(element)   => s"${MarshalPackage}ListType(${className(element)})"
    case Set(element)    => s"${MarshalPackage}SetType(${className(element)})"
    case Map(key, value) => s"${MarshalPackage}MapType(${className(key)},${className(value)})"
    case Tuple(elements) => s"${MarshalPackage}TupleType(${elements.map(className).mkString(",")})"
    case Udt(keyspace, name, fields) =>
      val fieldParts = fields.map((field, tpe) => s",${hexOf(field)}:${className(tpe)}")
      s"${MarshalPackage}UserType($keyspace,${hexOf(name)}${fieldParts.mkString})"
    case Vector(element, dimension) => s"$VectorClass(${className(element)} , $dimension)"
    case simple                     => MarshalPackage + classOf.getOrElse(simple, simple.toString)

  /** The type as CQL writes it, for messages: `int`, `text` (for [[Varchar]]), `list<int>`,
    * `map<text, frozen<tuple<int, int>>>`... Elements of collections, tuples and vectors that are
    * themselves collections, tuples or UDTs are wrapped in `frozen<...>`, as CQL requires there; a
    * UDT is `keyspace.name`; `Custom(name)` is `'name'`. Identifiers are written as they are,
    * without quoting.
    */
  def cqlName(dataType: DataType): String = dataType match
    case Custom(name)               => s"'$name'"
    case Ascii                      => "ascii"
    case Bigint                     => "bigint"
    case Blob                       => "blob"
    case Boolean                    => "boolean"
    case Counter                    => "counter"
    case Decimal                    => "decimal"
    case Double                     => "double"
    case Float                      => "float"
    case Int                        => "int"
    case Timestamp                  => "timestamp"
    case Uuid                       => "uuid"
    case Varchar                    => "text"
    case Varint                     => "varint"
    case Timeuuid                   => "timeuuid"
    case Inet                       => "inet"
    case Date                       => "date"
    case Time                       => "time"
    case Smallint                   => "smallint"
    case Tinyint                    => "tinyint"
    case Duration                   => "duration"
    case List(element)              => s"list<${cqlElementName(element)}>"
    case Set(element)               => s"set<${cqlElementName(element)}>"
    case Map(key, value)            => s"map<${cqlElementName(key)}, ${cqlElementName(value)}>"
    case Tuple(elements)            => s"tuple<${elements.map(cqlElementName).mkString(", ")}>"
    case Udt(keyspace, name, _)     => s"$keyspace.$name"
    case Vector(element, dimension) => s"vector<${cqlElementName(element)}, $dimension>"

  /** A collection, tuple or UDT element is frozen; anything else, vectors included, is written as
    * it is.
    */
  private def cqlElementName(element: DataType): String = element match
    case List(_) | Set(_) | Map(_, _) | Tuple(_) | Udt(_, _, _) => s"frozen<${cqlName(element)}>"
    case _                                                      => cqlName(element)

  /** Size in bytes of every value of `dataType` when it is fixed, as Cassandra's
    * `valueLengthIfFixed`: boolean 1; int and float 4; bigint, double and timestamp 8; uuid and
    * timeuuid 16; a vector of a fixed-size element `size × dimension`. `None` for every other type,
    * including smallint, tinyint, date, time and counter, which Cassandra treats as variable.
    * Decides the layout of [[CqlCodecs.vector]] elements.
    */
  def valueLengthIfFixed(dataType: DataType): Option[scala.Int] = dataType match
    case Boolean                     => Some(1)
    case Int | Float                 => Some(4)
    case Bigint | Double | Timestamp => Some(8)
    case Uuid | Timeuuid             => Some(16)
    case Vector(element, dimension)  =>
      valueLengthIfFixed(element).flatMap { size =>
        val total = size.toLong * dimension
        if total <= scala.Int.MaxValue then Some(total.toInt) else None
      }
    case _ => None

  private val simpleCodes: scala.List[(DataType, scala.Int)] = scala.List(
    Ascii     -> 0x0001,
    Bigint    -> 0x0002,
    Blob      -> 0x0003,
    Boolean   -> 0x0004,
    Counter   -> 0x0005,
    Decimal   -> 0x0006,
    Double    -> 0x0007,
    Float     -> 0x0008,
    Int       -> 0x0009,
    Timestamp -> 0x000b,
    Uuid      -> 0x000c,
    Varchar   -> 0x000d,
    Varint    -> 0x000e,
    Timeuuid  -> 0x000f,
    Inet      -> 0x0010,
    Date      -> 0x0011,
    Time      -> 0x0012,
    Smallint  -> 0x0013,
    Tinyint   -> 0x0014
  )
  private val codeOf: scala.collection.immutable.Map[DataType, scala.Int] = simpleCodes.toMap
  private val byCode: scala.collection.immutable.Map[scala.Int, DataType] =
    simpleCodes.map(_.swap).toMap

  /** Marshal class short names of the simple types, `Duration` included. */
  private val simpleClasses: scala.List[(DataType, String)] = scala.List(
    Ascii     -> "AsciiType",
    Bigint    -> "LongType",
    Blob      -> "BytesType",
    Boolean   -> "BooleanType",
    Counter   -> "CounterColumnType",
    Decimal   -> "DecimalType",
    Double    -> "DoubleType",
    Duration  -> "DurationType",
    Float     -> "FloatType",
    Int       -> "Int32Type",
    Timestamp -> "TimestampType",
    Uuid      -> "UUIDType",
    Varchar   -> "UTF8Type",
    Varint    -> "IntegerType",
    Timeuuid  -> "TimeUUIDType",
    Inet      -> "InetAddressType",
    Date      -> "SimpleDateType",
    Time      -> "TimeType",
    Smallint  -> "ShortType",
    Tinyint   -> "ByteType"
  )
  private val classOf: scala.collection.immutable.Map[DataType, String]  = simpleClasses.toMap
  private val simpleOf: scala.collection.immutable.Map[String, DataType] =
    simpleClasses.map(_.swap).toMap

  /** Composite marshal classes with parameters, see [[fromClassName]]. */
  private val compositeClasses: scala.List[String] = scala.List(
    "ListType",
    "SetType",
    "MapType",
    "TupleType",
    "UserType",
    "VectorType",
    "FrozenType",
    "ReversedType"
  )

  private val MarshalPackage: String = "org.apache.cassandra.db.marshal."

  private val CustomCode   = 0x0000
  private val DurationCode = 0x0015
  private val ListCode     = 0x0020
  private val MapCode      = 0x0021
  private val SetCode      = 0x0022
  private val UdtCode      = 0x0030
  private val TupleCode    = 0x0031

  /** The `[option]` codec: a `[short]` id followed by type parameters for custom and composite
    * types.
    *
    *   - [[Duration]] is id 0x0015 in v5 and `Custom(DurationClass)` in v4; id 0x0015 fails to
    *     decode in v4.
    *   - [[Vector]] is `Custom(className(vector))` in both versions.
    *   - A decoded `Custom(name)` becomes [[Duration]] or [[Vector]] when [[fromClassName]] parses
    *     `name` to one of them at the top level; any other name stays `Custom(name)`, even one that
    *     parses to another type.
    *   - Encoding `Custom(name)` fails when `name` parses to [[Duration]] or [[Vector]], and
    *     encoding a vector with a dimension ≤ 0 fails, so that encode and decode always agree.
    */
  def codec(version: ProtocolVersion): Codec[DataType] = new Codec[DataType]:
    def sizeBound: SizeBound = SizeBound.atLeast(16L)

    def encode(dataType: DataType): Attempt[BitVector] = encodeType(version, dataType, 0)

    def decode(bits: BitVector): Attempt[DecodeResult[DataType]] = decodeType(version, bits, 0)

  private def encodeType(
      version: ProtocolVersion,
      dataType: DataType,
      depth: scala.Int
  ): Attempt[BitVector] =
    if depth > MaxDepth then
      Attempt.failure(Err(s"type nesting exceeds the maximum depth of $MaxDepth"))
    else
      def id(code: scala.Int)   = Notation.short.encode(code)
      def nested(tpe: DataType) = encodeType(version, tpe, depth + 1)
      dataType match
        case Custom(name) =>
          fromClassName(name) match
            case Some(Duration) | Some(Vector(_, _)) =>
              Attempt.failure(
                Err(
                  s"custom type $name names a type that has its own case, use that case instead"
                )
              )
            case _ => concat(id(CustomCode), Notation.string.encode(name))
        case Duration =>
          version match
            case ProtocolVersion.V5 => id(DurationCode)
            case ProtocolVersion.V4 =>
              concat(id(CustomCode), Notation.string.encode(DurationClass))
        case vector @ Vector(element, dimension) =>
          val name = className(vector)
          if dimension <= 0 then
            Attempt.failure(Err(s"vector dimension $dimension must be positive"))
          else
            for
              _ <- nested(element)
              _ <-
                if fromClassName(name).contains(vector) then Attempt.successful(())
                else
                  Attempt.failure(
                    Err(s"vector $vector cannot be written as a marshal class name that reads back")
                  )
              bits <- concat(id(CustomCode), Notation.string.encode(name))
            yield bits
        case List(element)               => concat(id(ListCode), nested(element))
        case Set(element)                => concat(id(SetCode), nested(element))
        case Map(key, value)             => concat(id(MapCode), nested(key), nested(value))
        case Udt(keyspace, name, fields) =>
          concat(
            id(UdtCode),
            Notation.string.encode(keyspace),
            Notation.string.encode(name),
            Notation.short.encode(fields.size),
            concatAll(
              fields.map((field, tpe) => concat(Notation.string.encode(field), nested(tpe)))
            )
          )
        case Tuple(elements) =>
          concat(
            id(TupleCode),
            Notation.short.encode(elements.size),
            concatAll(elements.map(nested))
          )
        case simple =>
          Attempt.fromOption(codeOf.get(simple), Err(s"no type id for $simple")).flatMap(id)

  private def decodeType(
      version: ProtocolVersion,
      bits: BitVector,
      depth: scala.Int
  ): Attempt[DecodeResult[DataType]] =
    if depth > MaxDepth then
      Attempt.failure(Err(s"type nesting exceeds the maximum depth of $MaxDepth"))
    else
      def nested(rest: BitVector) = decodeType(version, rest, depth + 1)
      Notation.short.decode(bits).flatMap { case DecodeResult(code, rest) =>
        code match
          case CustomCode   => Notation.string.decode(rest).map(_.map(liftCustom))
          case DurationCode =>
            version match
              case ProtocolVersion.V4 =>
                Attempt.failure(
                  Err(
                    "type id 0x0015 (duration) is not defined in protocol v4, it is a custom type"
                  )
                )
              case ProtocolVersion.V5 => Attempt.successful(DecodeResult(Duration, rest))
          case ListCode => nested(rest).map(_.map(List(_)))
          case SetCode  => nested(rest).map(_.map(Set(_)))
          case MapCode  =>
            for
              key   <- nested(rest)
              value <- nested(key.remainder)
            yield value.map(Map(key.value, _))
          case UdtCode =>
            for
              keyspace <- Notation.string.decode(rest)
              name     <- Notation.string.decode(keyspace.remainder)
              count    <- Notation.short.decode(name.remainder)
              fields   <- decodeN(count.value, count.remainder) { bits =>
                Notation.string.decode(bits).flatMap { field =>
                  nested(field.remainder).map(_.map(field.value -> _))
                }
              }
            yield fields.map(Udt(keyspace.value, name.value, _))
          case TupleCode =>
            for
              count    <- Notation.short.decode(rest)
              elements <- decodeN(count.value, count.remainder)(nested)
            yield elements.map(Tuple(_))
          case other =>
            Attempt.fromOption(
              byCode.get(other).map(DecodeResult(_, rest)),
              Err(f"unknown type id 0x$other%04x")
            )
      }

  /** A decoded custom type name becomes [[Duration]] or [[Vector]] when it parses to one of them.
    */
  private def liftCustom(name: String): DataType = fromClassName(name) match
    case Some(Duration)              => Duration
    case Some(vector @ Vector(_, _)) => vector
    case _                           => Custom(name)

  private def decodeN[A](n: scala.Int, bits: BitVector)(
      decodeOne: BitVector => Attempt[DecodeResult[A]]
  ): Attempt[DecodeResult[scala.List[A]]] =
    (0 until n)
      .foldLeft(Attempt.successful(DecodeResult(scala.Vector.empty[A], bits))) { (acc, _) =>
        acc.flatMap { case DecodeResult(values, rest) =>
          decodeOne(rest).map(_.map(values :+ _))
        }
      }
      .map(_.map(_.toList))

  private def concat(parts: Attempt[BitVector]*): Attempt[BitVector] =
    concatAll(parts.toList)

  private def concatAll(parts: scala.List[Attempt[BitVector]]): Attempt[BitVector] =
    parts.foldLeft(Attempt.successful(BitVector.empty)) { (acc, part) =>
      acc.flatMap(bits => part.map(bits ++ _))
    }

  /** Hex of the UTF-8 bytes of `text`; text that is not valid UTF-16 is kept as it is, so that
    * [[fromClassName]] rejects it.
    */
  private def hexOf(text: String): String =
    ByteVector.encodeUtf8(text).fold(_ => text, _.toHex)

  /** Hex-encoded UTF-8 name; anything else, or an empty name, gives None. */
  private def decodeHex(hex: String): Option[String] =
    if hex.isEmpty || hex.length % 2 != 0 || !hex.forall(isHexDigit) then None
    else ByteVector.fromHex(hex).flatMap(_.decodeUtf8.toOption)

  // ---- marshal class name parser ----------------------------------------------------------------
  //
  // Recursive descent over the string. Every function takes the index where it starts and returns
  // the parsed value with the index just after it, or None. Nothing throws and nothing is mutable.

  /** A parsed type and the index just after it. */
  private type Parsed = Option[(DataType, scala.Int)]

  /** Index of the first character at or after `i` that fails `keep`, or the length of `s`. */
  @tailrec
  private def scanWhile(s: String, i: scala.Int)(keep: Char => Boolean): scala.Int =
    if i < s.length && keep(s.charAt(i)) then scanWhile(s, i + 1)(keep) else i

  private def isBlank(c: Char): Boolean = c == ' ' || c == '\t' || c == '\n'

  private def isDigit(c: Char): Boolean = c >= '0' && c <= '9'

  private def isHexDigit(c: Char): Boolean =
    isDigit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')

  /** Characters of a class name, a keyspace or a hex name: anything but blanks and delimiters. */
  private def isWordChar(c: Char): Boolean =
    !(isBlank(c) || c == '(' || c == ')' || c == ',' || c == ':')

  private def skipBlanks(s: String, i: scala.Int): scala.Int = scanWhile(s, i)(isBlank)

  /** The word starting at `i` (no blanks skipped), with the index just after it; possibly empty. */
  private def word(s: String, i: scala.Int): (String, scala.Int) =
    val end = scanWhile(s, i)(isWordChar)
    (s.substring(i, end), end)

  /** Index just after the `c` at or after `i` (blanks skipped), or None. */
  private def expect(s: String, i: scala.Int, c: Char): Option[scala.Int] =
    val at = skipBlanks(s, i)
    Option.when(at < s.length && s.charAt(at) == c)(at + 1)

  /** Index just after the parenthesis that closes the one at `i`, or None when unbalanced. */
  @tailrec
  private def closeOf(s: String, i: scala.Int, level: scala.Int): Option[scala.Int] =
    if i >= s.length then None
    else
      s.charAt(i) match
        case '('               => closeOf(s, i + 1, level + 1)
        case ')' if level == 1 => Some(i + 1)
        case ')'               => closeOf(s, i + 1, level - 1)
        case _                 => closeOf(s, i + 1, level)

  /** One type at `i` (blanks skipped first). `depth` is the nesting depth of this type. */
  private def parseType(s: String, i: scala.Int, depth: scala.Int): Parsed =
    if depth > MaxDepth then None
    else
      val start           = skipBlanks(s, i)
      val (name, nameEnd) = word(s, start)
      val open            = skipBlanks(s, nameEnd)
      val parameterised   = open < s.length && s.charAt(open) == '('
      val short           =
        if name.startsWith(MarshalPackage) then name.drop(MarshalPackage.length) else name
      if name.isEmpty then None
      else
        simpleOf.get(short) match
          case Some(simple) => if parameterised then None else Some((simple, nameEnd))
          case None if compositeClasses.contains(short) =>
            if parameterised then parseArgs(short, s, open + 1, depth + 1) else None
          case None =>
            if !parameterised then Some((Custom(name), nameEnd))
            else closeOf(s, open, 0).map(end => (Custom(s.substring(start, end)), end))

  /** The parameters of a composite class; `i` is just after its `(`, `depth` is that of each
    * parameter.
    */
  private def parseArgs(kind: String, s: String, i: scala.Int, depth: scala.Int): Parsed =
    kind match
      case "ListType" | "SetType" | "FrozenType" | "ReversedType" =>
        typeArgs(s, i, depth, Nil).flatMap {
          case (scala.List(element), end) => Some((wrap(kind, element), end))
          case _                          => None
        }
      case "MapType" =>
        typeArgs(s, i, depth, Nil).flatMap {
          case (scala.List(key, value), end) => Some((Map(key, value), end))
          case _                             => None
        }
      case "TupleType" =>
        typeArgs(s, i, depth, Nil).map { case (elements, end) => (Tuple(elements), end) }
      case "VectorType" => parseVector(s, i, depth)
      case "UserType"   => parseUserType(s, i, depth)
      case _            => None

  /** `FrozenType` and `ReversedType` are transparent; the collections wrap their element. */
  private def wrap(kind: String, element: DataType): DataType = kind match
    case "ListType" => List(element)
    case "SetType"  => Set(element)
    case _          => element

  /** Comma-separated types up to the closing parenthesis. `acc` holds the types read so far,
    * reversed. Tail-recursive, so a long parameter list cannot overflow the stack.
    */
  @tailrec
  private def typeArgs(
      s: String,
      i: scala.Int,
      depth: scala.Int,
      acc: scala.List[DataType]
  ): Option[(scala.List[DataType], scala.Int)] =
    parseType(s, i, depth) match
      case None             => None
      case Some((tpe, end)) =>
        val next = skipBlanks(s, end)
        if next < s.length && s.charAt(next) == ',' then typeArgs(s, next + 1, depth, tpe :: acc)
        else expect(s, end, ')').map(close => ((tpe :: acc).reverse, close))

  /** `VectorType(element , dimension)`: the dimension is a positive decimal Int. */
  private def parseVector(s: String, i: scala.Int, depth: scala.Int): Parsed =
    parseType(s, i, depth).flatMap { case (element, end) =>
      expect(s, end, ',').flatMap { dimensionAt =>
        val start     = skipBlanks(s, dimensionAt)
        val digitsEnd = scanWhile(s, start)(isDigit)
        s.substring(start, digitsEnd)
          .toLongOption
          .filter(n => n > 0 && n <= scala.Int.MaxValue)
          .flatMap(n => expect(s, digitsEnd, ')').map(close => (Vector(element, n.toInt), close)))
      }
    }

  /** `UserType(keyspace,hexName,hexField1:t1,...)`; `i` is just after the `(`. */
  private def parseUserType(s: String, i: scala.Int, depth: scala.Int): Parsed =
    val (keyspace, keyspaceEnd) = word(s, skipBlanks(s, i))
    if keyspace.isEmpty then None
    else
      expect(s, keyspaceEnd, ',').flatMap { nameAt =>
        val (hexName, hexEnd) = word(s, skipBlanks(s, nameAt))
        decodeHex(hexName).flatMap { typeName =>
          udtFields(s, hexEnd, depth, Nil).map { case (fields, end) =>
            (Udt(keyspace, typeName, fields), end)
          }
        }
      }

  /** The `,hexField:type` pairs of a UDT up to the closing parenthesis, accumulated reversed. */
  @tailrec
  private def udtFields(
      s: String,
      i: scala.Int,
      depth: scala.Int,
      acc: scala.List[(String, DataType)]
  ): Option[(scala.List[(String, DataType)], scala.Int)] =
    val at = skipBlanks(s, i)
    if at < s.length && s.charAt(at) == ')' then Some((acc.reverse, at + 1))
    else
      expect(s, at, ',') match
        case None          => None
        case Some(fieldAt) =>
          val (hexField, fieldEnd) = word(s, skipBlanks(s, fieldAt))
          decodeHex(hexField) match
            case None        => None
            case Some(field) =>
              expect(s, fieldEnd, ':') match
                case None         => None
                case Some(typeAt) =>
                  parseType(s, typeAt, depth) match
                    case None             => None
                    case Some((tpe, end)) => udtFields(s, end, depth, (field, tpe) :: acc)
