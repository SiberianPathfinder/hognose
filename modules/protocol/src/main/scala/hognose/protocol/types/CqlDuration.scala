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

/** A CQL `duration`: months, days and nanoseconds kept apart, because their lengths vary (a month
  * is not a fixed number of days, a day is not always 24 hours).
  *
  * Cassandra requires all three components to have the same sign; [[CqlCodecs.duration]] rejects
  * mixed signs.
  */
final case class CqlDuration(months: Int, days: Int, nanoseconds: Long)
