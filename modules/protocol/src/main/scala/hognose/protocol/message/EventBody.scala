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

import com.comcast.ip4s.{IpAddress, SocketAddress}
import scodec.{Attempt, Codec, DecodeResult, Err, SizeBound}
import scodec.bits.BitVector
import hognose.protocol.notation.Notation

/** Body of an EVENT response (spec §4.2.6): `<event_type:string>` then the event. */
enum EventBody:
  /** `TOPOLOGY_CHANGE`: `<change:string><node:inet>` */
  case TopologyChange(change: TopologyChangeType, node: SocketAddress[IpAddress])

  /** `STATUS_CHANGE`: `<change:string><node:inet>` */
  case StatusChange(change: StatusChangeType, node: SocketAddress[IpAddress])

  /** `SCHEMA_CHANGE`: see [[SchemaChange]]. */
  case SchemaChanged(change: SchemaChange)

object EventBody:
  /** Unknown event types or change names are a decoding error. */
  val codec: Codec[EventBody] = new Codec[EventBody]:
    def sizeBound: SizeBound = SizeBound.atLeast(48L)

    def encode(event: EventBody): Attempt[BitVector] = event match
      case EventBody.TopologyChange(change, node) =>
        Wire.concat(
          Notation.string.encode(EventType.TopologyChange.name),
          Notation.string.encode(change.name),
          Notation.inet.encode(node)
        )
      case EventBody.StatusChange(change, node) =>
        Wire.concat(
          Notation.string.encode(EventType.StatusChange.name),
          Notation.string.encode(change.name),
          Notation.inet.encode(node)
        )
      case EventBody.SchemaChanged(change) =>
        Wire.concat(
          Notation.string.encode(EventType.SchemaChange.name),
          SchemaChange.codec.encode(change)
        )

    def decode(bits: BitVector): Attempt[DecodeResult[EventBody]] =
      Notation.string.decode(bits).flatMap { case DecodeResult(eventType, rest) =>
        decodeBody(eventType, rest)
      }

  /** Reads the body that follows the event type name. */
  private def decodeBody(eventType: String, bits: BitVector): Attempt[DecodeResult[EventBody]] =
    eventType match
      case EventType.TopologyChange.name =>
        for
          change <- named("topology change", TopologyChangeType.values.toList)(_.name)
            .decode(bits)
          node <- Notation.inet.decode(change.remainder)
        yield DecodeResult(EventBody.TopologyChange(change.value, node.value), node.remainder)
      case EventType.StatusChange.name =>
        for
          change <- named("status change", StatusChangeType.values.toList)(_.name)
            .decode(bits)
          node <- Notation.inet.decode(change.remainder)
        yield DecodeResult(EventBody.StatusChange(change.value, node.value), node.remainder)
      case EventType.SchemaChange.name =>
        SchemaChange.codec.decode(bits).map(_.map(EventBody.SchemaChanged(_)))
      case other => Attempt.failure(Err(s"unknown event type $other"))

  /** A `[string]` that must name one of `all`. */
  private def named[A](what: String, all: List[A])(nameOf: A => String): Codec[A] =
    Notation.string.exmap(
      name => Attempt.fromOption(all.find(nameOf(_) == name), Err(s"unknown $what $name")),
      a => Attempt.successful(nameOf(a))
    )

/** `NEW_NODE` or `REMOVED_NODE`. Servers may also send `MOVED_NODE`, which the v4 spec no longer
  * lists.
  */
enum TopologyChangeType(val name: String):
  case NewNode     extends TopologyChangeType("NEW_NODE")
  case RemovedNode extends TopologyChangeType("REMOVED_NODE")
  case MovedNode   extends TopologyChangeType("MOVED_NODE")

/** `UP` or `DOWN`. */
enum StatusChangeType(val name: String):
  case Up   extends StatusChangeType("UP")
  case Down extends StatusChangeType("DOWN")
