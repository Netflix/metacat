/*
 *
 * Copyright 2026 Netflix, Inc.
 *
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 *
 */
package com.netflix.metacat.common.server.util

import spock.lang.Specification
import spock.lang.Unroll

import java.security.KeyPairGenerator
import java.security.interfaces.RSAPrivateCrtKey

/**
 * Tests for PrivateKeyUtils.
 *
 * @author louiss
 */
class PrivateKeyUtilsSpec extends Specification {
    def "parses a PKCS#8 PEM private key"() {
        given:
        def keyPair = KeyPairGenerator.getInstance('RSA').with { initialize(2048); generateKeyPair() }
        def pem = "-----BEGIN PRIVATE KEY-----\n${Base64.mimeEncoder.encodeToString(keyPair.private.encoded)}\n-----END PRIVATE KEY-----\n"

        when:
        def key = PrivateKeyUtils.parsePkcs8Pem(pem)

        then:
        key instanceof RSAPrivateCrtKey
        key.encoded == keyPair.private.encoded
    }

    @Unroll
    def "rejects #description"() {
        when:
        PrivateKeyUtils.parsePkcs8Pem(pem)

        then:
        thrown(IllegalArgumentException)

        where:
        description              | pem
        'null'                   | null
        'a PKCS#1 key'           | '-----BEGIN RSA PRIVATE KEY-----\nabc\n-----END RSA PRIVATE KEY-----'
        'invalid bytes'          | '-----BEGIN PRIVATE KEY-----\nnot-base64!\n-----END PRIVATE KEY-----'
        'footer before header'   | '-----END PRIVATE KEY-----\nabc\n-----BEGIN PRIVATE KEY-----'
    }
}
