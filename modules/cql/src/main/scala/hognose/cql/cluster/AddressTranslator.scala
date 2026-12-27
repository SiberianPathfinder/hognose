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

import com.comcast.ip4s.{Host, IpAddress, SocketAddress}

/** Turns the address a node advertises in the system tables (and that events name it by) into the
  * address to connect to: for NAT, Docker port mappings, Kubernetes or cloud setups where nodes
  * advertise private addresses.
  */
trait AddressTranslator:
  def translate(address: SocketAddress[IpAddress]): SocketAddress[Host]

object AddressTranslator:
  /** Connects to the advertised addresses as they are. */
  val identity: AddressTranslator = address => address

  /** Looks each address up in `table`; addresses not in it are used as they are. */
  def fromMap(table: Map[SocketAddress[IpAddress], SocketAddress[Host]]): AddressTranslator =
    address => table.getOrElse(address, address)
