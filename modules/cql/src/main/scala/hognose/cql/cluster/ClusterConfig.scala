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

import scala.concurrent.duration.*

/** Settings of a session over a cluster ([[hognose.cql.Session.cluster]]).
  *
  * @param connectionsPerNode
  *   connections kept open to each node that serves requests; one is usually enough, as requests
  *   are multiplexed.
  * @param reconnection
  *   the waits between attempts to reconnect to a node, and to find a new control connection.
  * @param addressTranslator
  *   turns the addresses nodes advertise into addresses to connect to.
  * @param schemaAgreementTimeout
  *   after a statement changes the schema, how long to wait for every node that is up, in every
  *   data center, to report the same schema version; the statement then returns either way. Zero
  *   does not wait.
  * @param schemaAgreementInterval
  *   how often the schema versions are read meanwhile.
  * @param prepareOnAllNodes
  *   whether a statement prepared on one node is prepared, in the background, on every other node
  *   that is up, and the cached statements on a node that comes (back) up; otherwise each node
  *   prepares a statement when it first reports it unknown.
  */
final case class ClusterConfig(
    loadBalancing: LoadBalancing = LoadBalancing(),
    retryPolicy: RetryPolicy = RetryPolicy.default,
    speculativeExecution: SpeculativeExecution = SpeculativeExecution.Off,
    connectionsPerNode: Int = 1,
    reconnection: Backoff = Backoff(),
    addressTranslator: AddressTranslator = AddressTranslator.identity,
    schemaAgreementTimeout: FiniteDuration = 10.seconds,
    schemaAgreementInterval: FiniteDuration = 200.millis,
    prepareOnAllNodes: Boolean = true
)
