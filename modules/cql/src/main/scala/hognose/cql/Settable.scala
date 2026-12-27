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

/** A bound value that can also be left out. Binding [[Null]] deletes the column and leaves a
  * tombstone; binding [[Settable.Unset]] leaves the column as it is, so one prepared UPDATE can
  * change any subset of columns.
  *
  * Only a whole bind marker can be unset: inside a tuple or a UDT, [[Settable.Unset]] fails to
  * encode.
  */
enum Settable[+A]:
  case Present(value: A)
  case Null
  case Unset

object Settable:
  /** `Some(a)` is [[Present]], `None` is [[Null]]. */
  def fromOption[A](option: Option[A]): Settable[A] = option.fold(Null)(Present(_))
