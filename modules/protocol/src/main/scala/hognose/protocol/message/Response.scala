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

import scodec.bits.ByteVector
import hognose.protocol.frame.Opcode

/** Messages sent by the server (spec §4.2). */
enum Response(val opcode: Opcode):
  case Error(error: ErrorBody) extends Response(Opcode.Error)

  /** Empty body. */
  case Ready extends Response(Opcode.Ready)

  /** `<authenticator:string>`, the server-side authenticator class. */
  case Authenticate(authenticator: String) extends Response(Opcode.Authenticate)

  /** `<options:string multimap>` */
  case Supported(options: Map[String, List[String]]) extends Response(Opcode.Supported)

  case Result(result: ResultBody) extends Response(Opcode.Result)

  case Event(event: EventBody) extends Response(Opcode.Event)

  /** `<token:bytes>` */
  case AuthChallenge(token: Option[ByteVector]) extends Response(Opcode.AuthChallenge)

  /** `<token:bytes>` */
  case AuthSuccess(token: Option[ByteVector]) extends Response(Opcode.AuthSuccess)
