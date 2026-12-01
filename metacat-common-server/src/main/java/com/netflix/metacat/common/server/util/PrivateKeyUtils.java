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
package com.netflix.metacat.common.server.util;

import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PrivateKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;

/**
 * Private key helpers.
 *
 * @author louiss
 */
public final class PrivateKeyUtils {
    private static final String PEM_HEADER = "-----BEGIN PRIVATE KEY-----";
    private static final String PEM_FOOTER = "-----END PRIVATE KEY-----";

    private PrivateKeyUtils() {
    }

    /**
     * Parses an unencrypted PKCS#8 PEM RSA private key.
     *
     * @param pem the PEM text
     * @return the private key
     */
    public static PrivateKey parsePkcs8Pem(final String pem) {
        if (pem == null) {
            throw new IllegalArgumentException("Expected a PKCS#8 PEM private key");
        }
        final int header = pem.indexOf(PEM_HEADER);
        final int footer = pem.indexOf(PEM_FOOTER);
        if (header < 0 || footer < header) {
            throw new IllegalArgumentException("Expected a PKCS#8 PEM private key");
        }
        final String base64 = pem.substring(header + PEM_HEADER.length(), footer).replaceAll("\\s", "");
        try {
            final PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(Base64.getDecoder().decode(base64));
            return KeyFactory.getInstance("RSA").generatePrivate(spec);
        } catch (IllegalArgumentException | GeneralSecurityException e) {
            throw new IllegalArgumentException("Unable to parse the PKCS#8 PEM private key", e);
        }
    }
}
