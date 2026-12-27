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

package hognose.cql.cluster

import scala.concurrent.duration.FiniteDuration

/** Whether a slow idempotent request is also sent to other nodes, the first answer winning. */
enum SpeculativeExecution:
  case Off

  /** After each `delay` without an answer, one more execution starts on the next node of the query
    * plan, up to `maxExecutions` executions in all (the first one included). The first execution to
    * succeed wins and the others are cancelled; the request fails only when every execution has
    * failed. Statements that are not idempotent never speculate.
    */
  case Constant(delay: FiniteDuration, maxExecutions: Int)
