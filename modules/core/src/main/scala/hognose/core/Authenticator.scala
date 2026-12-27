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

import cats.ApplicativeThrow
import scodec.bits.ByteVector
import hognose.protocol.message.Request

/** SASL authentication for the native protocol (spec §4.2.3, §4.2.7, §4.2.8).
  *
  * When the server answers STARTUP with AUTHENTICATE, the connection starts a session for the
  * server's authenticator class, sends its initial response, answers every AUTH_CHALLENGE with
  * [[AuthSession.evaluateChallenge]], and finishes with [[AuthSession.onSuccess]] on AUTH_SUCCESS.
  * Effects allow credentials to be fetched (e.g. from a secret store) when a connection opens.
  */
trait Authenticator[F[_]]:
  /** A fresh session for one connection. `serverAuthenticator` is the class named in AUTHENTICATE,
    * e.g. `org.apache.cassandra.auth.PasswordAuthenticator`. Fail to refuse that authenticator.
    */
  def session(serverAuthenticator: String): F[AuthSession[F]]

/** One authentication exchange. */
trait AuthSession[F[_]]:
  /** The token of the first AUTH_RESPONSE. */
  def initialResponse: F[Option[ByteVector]]

  /** The token answering an AUTH_CHALLENGE. */
  def evaluateChallenge(challenge: Option[ByteVector]): F[Option[ByteVector]]

  /** Called with the AUTH_SUCCESS token; fail to reject the server's final message. */
  def onSuccess(token: Option[ByteVector]): F[Unit]

object Authenticator:
  /** SASL PLAIN, as `PasswordAuthenticator` expects: the initial response is
    * `\u0000username\u0000password`; challenges are not expected and fail the session. Accepts any
    * server authenticator class, as the DataStax drivers do.
    */
  def plainText[F[_]](username: String, password: String)(using
      F: ApplicativeThrow[F]
  ): Authenticator[F] =
    new Authenticator[F]:
      def session(serverAuthenticator: String): F[AuthSession[F]] =
        F.pure(new AuthSession[F]:
          def initialResponse: F[Option[ByteVector]] =
            Request
              .plainAuth(username, password)
              .fold(
                err => F.raiseError(new IllegalArgumentException(err.messageWithContext)),
                response => F.pure(response.token)
              )
          def evaluateChallenge(challenge: Option[ByteVector]): F[Option[ByteVector]] =
            F.raiseError(new IllegalStateException("PLAIN does not take server challenges"))
          def onSuccess(token: Option[ByteVector]): F[Unit] = F.unit)
