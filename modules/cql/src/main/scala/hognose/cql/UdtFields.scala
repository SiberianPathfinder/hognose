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

import cats.InvariantSemigroupal
import org.typelevel.twiddles.TwiddleSyntax

/** The fields of a UDT codec: one name per column of `codec`, in order. Made with
  * [[codec.all.field]], combined with `*:` like codecs, and turned into a codec with
  * [[codec.all.udt]].
  */
final class UdtFields[A] private[cql] (val names: List[String], val codec: Codec[A]):

  def imap[B](f: A => B)(g: B => A): UdtFields[B] = UdtFields(names, codec.imap(f)(g))

  def product[B](that: UdtFields[B]): UdtFields[(A, B)] =
    UdtFields(names ++ that.names, codec.product(that.codec))

object UdtFields extends TwiddleSyntax[UdtFields]:

  given InvariantSemigroupal[UdtFields] with
    def imap[A, B](fa: UdtFields[A])(f: A => B)(g: B => A): UdtFields[B]     = fa.imap(f)(g)
    def product[A, B](fa: UdtFields[A], fb: UdtFields[B]): UdtFields[(A, B)] = fa.product(fb)
