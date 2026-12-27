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

import com.comcast.ip4s.{IpAddress, SocketAddress}

import java.util.UUID

/** How a request ran: the node that answered it, and what the server sent along with the result.
  *
  * @param coordinator
  *   the node that answered, after any retries and speculative executions.
  * @param tracingId
  *   set when the statement asked for tracing ([[StatementOptions.tracing]]); read the trace with
  *   [[QueryTrace.fetch]].
  * @param warnings
  *   the server's warnings, e.g. about a large batch or many tombstones.
  */
final case class ExecutionInfo(
    coordinator: SocketAddress[IpAddress],
    tracingId: Option[UUID],
    warnings: List[String]
)
