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

import com.comcast.ip4s.{IpAddress, SocketAddress}

import java.util.UUID

/** A node as a row of `system.local`, `system.peers_v2` or `system.peers` describes it.
  *
  * @param rpcAddress
  *   the address and native port clients reach the node at, as the node advertises it
  *   (untranslated); server events name nodes by this address.
  * @param tokens
  *   its tokens on the `Murmur3Partitioner` ring; entries that are not decimal longs (another
  *   partitioner) are left out.
  */
final case class NodeInfo(
    hostId: UUID,
    rpcAddress: SocketAddress[IpAddress],
    datacenter: String,
    rack: String,
    tokens: Set[Token],
    releaseVersion: Option[String],
    schemaVersion: Option[UUID]
)
