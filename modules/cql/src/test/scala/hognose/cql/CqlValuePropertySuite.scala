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

import munit.ScalaCheckSuite
import org.scalacheck.{Arbitrary, Gen}
import org.scalacheck.Prop.forAll
import hognose.cql.CqlValue as V
import hognose.protocol.{Generators, Value}
import hognose.protocol.types.{CqlDuration, DataType}

import java.time.{Instant, LocalDate, LocalTime}
import java.util.UUID

/** [[CqlValue.codec]] reads back what it writes for values of any type, and [[CqlValue.decode]]
  * never fails, whatever the bytes.
  */
class CqlValuePropertySuite extends ScalaCheckSuite:

  /** Types whose UDTs have distinct field names: fields are matched by name when encoding. */
  private def distinctFields(dataType: DataType): Boolean = dataType match
    case DataType.List(e)           => distinctFields(e)
    case DataType.Set(e)            => distinctFields(e)
    case DataType.Map(k, v)         => distinctFields(k) && distinctFields(v)
    case DataType.Vector(e, _)      => distinctFields(e)
    case DataType.Tuple(es)         => es.forall(distinctFields)
    case DataType.Udt(_, _, fields) =>
      fields.map(_._1).distinct.size == fields.size && fields.forall(f => distinctFields(f._2))
    case _ => true

  private val types: Gen[DataType] = Generators.dataType.suchThat(distinctFields)

  private def few[A](gen: Gen[A]): Gen[List[A]] = Gen.choose(0, 3).flatMap(Gen.listOfN(_, gen))

  private val timeBasedUuid: Gen[UUID] =
    Gen.zip(Arbitrary.arbLong.arbitrary, Arbitrary.arbLong.arbitrary).map { (msb, lsb) =>
      new UUID((msb & ~0xf000L) | 0x1000L, (lsb & 0x3fffffffffffffffL) | 0x8000000000000000L)
    }

  private val duration: Gen[CqlDuration] =
    for
      negative <- Arbitrary.arbBool.arbitrary
      months   <- Gen.choose(0, Int.MaxValue)
      days     <- Gen.choose(0, Int.MaxValue)
      nanos    <- Gen.choose(0L, Long.MaxValue)
    yield
      val sign = if negative then -1 else 1
      CqlDuration(sign * months, sign * days, sign.toLong * nanos)

  /** A non-null value of `dataType`; floats are never NaN, which is not equal to itself. */
  private def valueOf(dataType: DataType): Gen[CqlValue] = dataType match
    case DataType.Ascii =>
      Gen.listOf(Gen.choose(0, 0x7f)).map(cs => V.Text(cs.map(_.toChar).mkString))
    case DataType.Varchar                   => Generators.utf8String.map(V.Text(_))
    case DataType.Blob                      => Generators.byteVector.map(V.Blob(_))
    case DataType.Boolean                   => Arbitrary.arbBool.arbitrary.map(V.Boolean(_))
    case DataType.Tinyint                   => Arbitrary.arbByte.arbitrary.map(V.Tinyint(_))
    case DataType.Smallint                  => Arbitrary.arbShort.arbitrary.map(V.Smallint(_))
    case DataType.Int                       => Arbitrary.arbInt.arbitrary.map(V.Int(_))
    case DataType.Bigint | DataType.Counter => Arbitrary.arbLong.arbitrary.map(V.Bigint(_))
    case DataType.Varint                    => Arbitrary.arbBigInt.arbitrary.map(V.Varint(_))
    case DataType.Float   => Arbitrary.arbFloat.arbitrary.suchThat(!_.isNaN).map(V.Float(_))
    case DataType.Double  => Arbitrary.arbDouble.arbitrary.suchThat(!_.isNaN).map(V.Double(_))
    case DataType.Decimal =>
      Gen.zip(Gen.choose(-1000, 1000), Arbitrary.arbBigInt.arbitrary).map { (scale, unscaled) =>
        V.Decimal(BigDecimal(new java.math.BigDecimal(unscaled.bigInteger, scale)))
      }
    case DataType.Uuid      => Generators.uuid.map(V.Uuid(_))
    case DataType.Timeuuid  => timeBasedUuid.map(V.Timeuuid(_))
    case DataType.Inet      => Gen.oneOf(Generators.ipv4, Generators.ipv6).map(V.Inet(_))
    case DataType.Timestamp =>
      Arbitrary.arbLong.arbitrary.map(ms => V.Timestamp(Instant.ofEpochMilli(ms)))
    case DataType.Date =>
      Gen.choose(-(1L << 31), (1L << 31) - 1).map(d => V.Date(LocalDate.ofEpochDay(d)))
    case DataType.Time =>
      Gen.choose(0L, 86399999999999L).map(n => V.Time(LocalTime.ofNanoOfDay(n)))
    case DataType.Duration       => duration.map(V.Duration(_))
    case DataType.List(e)        => few(valueOf(e)).map(V.List(_))
    case DataType.Set(e)         => few(valueOf(e)).map(V.Set(_))
    case DataType.Map(k, v)      => few(Gen.zip(valueOf(k), valueOf(v))).map(V.Map(_))
    case DataType.Vector(e, dim) => Gen.listOfN(dim, valueOf(e)).map(V.Vector(_))
    case DataType.Tuple(es)      =>
      Gen
        .sequence[List[Option[CqlValue]], Option[CqlValue]](es.map(e => Gen.option(valueOf(e))))
        .map(V.Tuple(_))
    case DataType.Udt(_, _, fields) =>
      Gen
        .sequence[List[Option[CqlValue]], Option[CqlValue]](
          fields.map(f => Gen.option(valueOf(f._2)))
        )
        .map(values => V.Udt(fields.map(_._1).zip(values)))
    case DataType.Custom(_) => Generators.byteVector.map(b => V.Raw(dataType, b, None))

  private val typedValues: Gen[(DataType, CqlValue)] =
    types.flatMap(t => valueOf(t).map(t -> _))

  property("a value of any type encodes and decodes back to itself"):
    forAll(typedValues) { (dataType, value) =>
      val codec = CqlValue.codec(dataType)
      codec.encodeValue(value) match
        case Right(Value.Present(bytes)) =>
          codec.decodeValue(Some(bytes)) == Right(value) &&
          CqlValue.decode(dataType, bytes) == value
        case _ => false
    }

  property("decoding any bytes as any type gives a value or Raw, without failing"):
    forAll(Generators.dataType, Generators.byteVector) { (dataType, bytes) =>
      CqlValue.decode(dataType, bytes) match
        case V.Raw(t, b, error) =>
          t == dataType && b == bytes && (error.nonEmpty || dataType.isInstanceOf[DataType.Custom])
        case _ => true
    }

  property("a literal is written for every value"):
    forAll(typedValues)((_, value) => value.toCql.nonEmpty)
