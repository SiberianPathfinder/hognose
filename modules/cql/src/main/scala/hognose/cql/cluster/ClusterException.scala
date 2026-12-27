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

import com.comcast.ip4s.{Host, SocketAddress}
import hognose.core.WireText

/** A failure of the cluster layer: finding nodes and choosing them for requests. */
sealed abstract class ClusterException(message: String) extends RuntimeException(message)

/** A system table does not hold what the driver needs, e.g. a `system.local` row without `host_id`.
  * The message is `"<table>: <reason>"`.
  */
final case class MalformedSystemTable(table: String, reason: String)
    extends ClusterException(s"$table: $reason")

/** Every node a request could go to failed it, or none was up. `errors` lists the failed attempts
  * in order, each with the node's address. The message is `"No node could run: <statement>"` with
  * `"  <address>: <error message>"` per attempt (further lines of an error message indented by four
  * spaces), or `"No node is up to run: <statement>"` when there was no attempt.
  */
final case class NoNodeAvailable(
    statement: String,
    errors: List[(SocketAddress[Host], Throwable)]
) extends ClusterException(
      if errors.isEmpty then s"No node is up to run: ${WireText.withoutPasswords(statement)}"
      else
        (s"No node could run: ${WireText.withoutPasswords(statement)}" :: errors.map(
          (address, error) =>
            s"  $address: ${String.valueOf(error.getMessage).replace("\n", "\n    ")}"
        )).mkString("\n")
    )
