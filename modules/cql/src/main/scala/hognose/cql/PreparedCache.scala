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

import cats.effect.{Concurrent, Deferred, Ref}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import scodec.bits.ByteVector
import hognose.protocol.message.ColumnSpec

import java.util.concurrent.CancellationException

/** What the server returned for one PREPARE.
  *
  * @param resultMetadataId
  *   v5 only: the id of `resultColumns`, sent back with every EXECUTE; replaced when a Rows result
  *   reports Metadata_changed.
  * @param variables
  *   the bind markers.
  * @param resultColumns
  *   the columns of the rows, empty when the statement returns none.
  */
private[cql] final case class PreparedStatement(
    id: ByteVector,
    resultMetadataId: Option[ByteVector],
    variables: List[ColumnSpec],
    partitionKeyIndices: List[Int],
    resultColumns: List[ColumnSpec]
)

/** The prepared statements of one session, by statement text and keyspace.
  *
  * Concurrent [[get]]s of a statement that is not cached share one PREPARE. A PREPARE that fails or
  * is cancelled leaves nothing behind, so the next [[get]] tries again; the callers waiting for it
  * fail with its error (a `CancellationException` when it was cancelled). Beyond `maxSize`
  * statements, the least recently used one is dropped.
  */
private[cql] final class PreparedCache[F[_]] private (
    maxSize: Int,
    state: Ref[F, PreparedCache.State[F]]
)(using F: Concurrent[F]):
  import PreparedCache.*

  /** The cached statement for `key`, or the result of `prepare`, which is cached on success. */
  def get(key: Key)(prepare: F[PreparedStatement]): F[PreparedStatement] =
    // from the insert on, only `prepare` and the wait for it are cancelable: a cancel in between
    // would leave an entry that nothing completes
    F.uncancelable { poll =>
      Deferred[F, Result].flatMap { fresh =>
        state.modify { s =>
          s.entries.get(key) match
            case Some(entry) => (s.touch(key), poll(entry.slot.get).rethrow)
            case None        =>
              (s.insert(key, Entry(fresh, s.clock), maxSize), load(key, fresh, poll(prepare)))
        }.flatten
      }
    }

  /** Drops `key` when it is cached with prepared id `id`, after the server reported it unknown. An
    * entry with another id (prepared again meanwhile) or still loading stays.
    */
  def invalidate(key: Key, id: ByteVector): F[Unit] =
    state.get.map(_.entries.get(key)).flatMap {
      case None        => F.unit
      case Some(entry) =>
        entry.slot.tryGet.flatMap {
          case Some(Right(statement)) if statement.id == id => remove(key, entry.slot)
          case _                                            => F.unit
        }
    }

  /** Replaces the cached statement for `key` with `statement` (after Metadata_changed), when the
    * cached one has the same prepared id.
    */
  def replace(key: Key, statement: PreparedStatement): F[Unit] =
    Deferred[F, Result].flatMap { slot =>
      slot.complete(Right(statement)) *>
        state.get.map(_.entries.get(key)).flatMap {
          case None        => F.unit
          case Some(entry) =>
            entry.slot.tryGet.flatMap {
              case Some(Right(cached)) if cached.id == statement.id =>
                state.update { s =>
                  s.entries.get(key) match
                    case Some(current) if current.slot eq entry.slot =>
                      s.copy(entries = s.entries.updated(key, current.copy(slot = slot)))
                    case _ => s
                }
              case _ => F.unit
            }
        }
    }

  /** Number of cached or loading statements. */
  def size: F[Int] = state.get.map(_.entries.size)

  /** The keys of the statements prepared so far (not those still loading or failed). */
  def keys: F[List[Key]] =
    state.get
      .flatMap(
        _.entries.toList.filterA((_, entry) =>
          entry.slot.tryGet.map {
            case Some(Right(_)) => true
            case _              => false
          }
        )
      )
      .map(_.map(_._1))

  /** Runs `prepare` for the entry whose slot is `slot` and completes the slot with the outcome. To
    * run uncancelable, except `prepare`.
    */
  private def load(key: Key, slot: Deferred[F, Result], prepare: F[PreparedStatement]) =
    prepare
      .onCancel(
        slot.complete(Left(new CancellationException("PREPARE was cancelled"))) *>
          remove(key, slot)
      )
      .attempt
      .flatMap { result =>
        slot.complete(result) *>
          result.fold(_ => remove(key, slot), _ => F.unit) *>
          F.fromEither(result)
      }

  /** Drops `key` if its entry still has `slot`. */
  private def remove(key: Key, slot: Deferred[F, Result]): F[Unit] =
    state.update { s =>
      s.entries.get(key) match
        case Some(entry) if entry.slot eq slot => s.copy(entries = s.entries - key)
        case _                                 => s
    }

private[cql] object PreparedCache:

  /** A statement's text and the keyspace it was prepared in. */
  final case class Key(statement: String, keyspace: Option[String])

  private type Result = Either[Throwable, PreparedStatement]

  private final case class Entry[F[_]](slot: Deferred[F, Result], lastUse: Long)

  /** `clock` counts uses, to find the least recently used entry. */
  private final case class State[F[_]](entries: Map[Key, Entry[F]], clock: Long):
    def touch(key: Key): State[F] =
      copy(
        entries = entries.updatedWith(key)(_.map(_.copy(lastUse = clock))),
        clock = clock + 1
      )

    def insert(key: Key, entry: Entry[F], maxSize: Int): State[F] =
      val added = entries.updated(key, entry)
      val kept  =
        if added.size <= maxSize then added
        else added - added.minBy((_, e) => e.lastUse)._1
      State(kept, clock + 1)

  /** An empty cache of at most `maxSize` statements (at least one). */
  def apply[F[_]: Concurrent](maxSize: Int): F[PreparedCache[F]] =
    Ref[F]
      .of(State[F](Map.empty, 0L))
      .map(state => new PreparedCache[F](maxSize.max(1), state))
