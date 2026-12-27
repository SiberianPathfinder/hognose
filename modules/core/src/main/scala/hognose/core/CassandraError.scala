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

package hognose.core

import com.comcast.ip4s.{IpAddress, SocketAddress}
import hognose.protocol.Consistency
import hognose.protocol.message.{ErrorBody, ErrorKind, FailureReason, WriteType}

/** The server answered a request with ERROR (spec §8).
  *
  * @param statement
  *   the CQL text of the failed QUERY or PREPARE, when there is one; shown in the message.
  */
final case class CassandraError(
    remote: SocketAddress[IpAddress],
    error: ErrorBody,
    statement: Option[String]
) extends RuntimeException(CassandraError.describe(remote, error, statement)):
  def kind: ErrorKind = error.kind

object CassandraError:
  /** `"<ErrorKind name> from <remote>: <server message>"`, then the code-specific details that help
    * diagnose it (consistency, received/blockFor, write type, failure reasons, keyspace and table,
    * prepared id in hex), then the statement on its own line when known. Passwords are left out: a
    * SyntaxError quotes the statement, so when that mentions a password only the position is kept.
    * `error` has the server's message as it is.
    */
  def describe(
      remote: SocketAddress[IpAddress],
      error: ErrorBody,
      statement: Option[String]
  ): String =
    val message = WireText.serverMessage(error, statement.getOrElse(""))
    val head    = s"${error.kind.productPrefix} from $remote: $message"
    val lines   = List(head) ++ details(error.kind).map(text => s"  $text").toList ++
      statement.map(text => s"statement: ${WireText.withoutPasswords(text)}").toList
    lines.mkString("\n")

  /** The code-specific facts of an error, on one line; `None` for codes that carry none. */
  private def details(kind: ErrorKind): Option[String] =
    kind match
      case ErrorKind.Unavailable(cl, required, alive) =>
        Some(s"consistency ${cqlName(cl)}, required $required, alive $alive")
      case ErrorKind.WriteTimeout(cl, received, blockFor, writeType, contentions) =>
        Some(
          s"consistency ${cqlName(cl)}, received $received of $blockFor, " +
            s"write type ${WriteType.name(writeType)}" +
            contentions.fold("")(count => s", contentions $count")
        )
      case ErrorKind.ReadTimeout(cl, received, blockFor, dataPresent) =>
        Some(
          s"consistency ${cqlName(cl)}, received $received of $blockFor, data present $dataPresent"
        )
      case ErrorKind.ReadFailure(cl, received, blockFor, numFailures, dataPresent, reasons) =>
        Some(
          s"consistency ${cqlName(cl)}, received $received of $blockFor, " +
            s"$numFailures failures, data present $dataPresent" + reasonsText(reasons)
        )
      case ErrorKind.WriteFailure(cl, received, blockFor, numFailures, writeType, reasons) =>
        Some(
          s"consistency ${cqlName(cl)}, received $received of $blockFor, " +
            s"$numFailures failures, write type ${WriteType.name(writeType)}" +
            reasonsText(reasons)
        )
      case ErrorKind.CasWriteUnknown(cl, received, blockFor) =>
        Some(s"consistency ${cqlName(cl)}, received $received of $blockFor")
      case ErrorKind.FunctionFailure(keyspace, function, argTypes) =>
        Some(s"function $keyspace.$function(${argTypes.mkString(", ")})")
      case ErrorKind.AlreadyExists(keyspace, table) =>
        Some(if table.isEmpty then s"keyspace $keyspace" else s"table $keyspace.$table")
      case ErrorKind.Unprepared(id)   => Some(s"prepared id ${id.toHex}")
      case ErrorKind.Unknown(code, _) => Some(f"error code 0x$code%04x")
      case _                          => None

  /** CQL names, such as `QUORUM` and `LOCAL_ONE`. */
  private def cqlName(consistency: Consistency): String =
    consistency.productPrefix.replaceAll("(?<=[a-z])(?=[A-Z])", "_").toUpperCase

  /** `, failure reasons: <ip>=<reason>, ...`, or nothing when the server gave none. */
  private def reasonsText(reasons: Map[IpAddress, FailureReason]): String =
    if reasons.isEmpty then ""
    else
      ", failure reasons: " + reasons.toList
        .sortBy(_._1.toString)
        .map { case (ip, reason) => s"$ip=${reasonName(reason)}" }
        .mkString(", ")

  private def reasonName(reason: FailureReason): String =
    reason match
      case FailureReason.Other(code) => f"Other(0x$code%04x)"
      case listed                    => listed.productPrefix
