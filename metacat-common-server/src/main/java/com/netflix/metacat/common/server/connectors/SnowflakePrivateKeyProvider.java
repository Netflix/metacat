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
package com.netflix.metacat.common.server.connectors;

import java.security.PrivateKey;
import java.util.Map;

/**
 * Service Provider Interface for the private key used by Snowflake catalogs with
 * {@code snowflake.auth.mode=key-pair}.
 *
 * @author louiss
 */
@FunctionalInterface
public interface SnowflakePrivateKeyProvider {
    /**
     * Returns the current RSA private key for the catalog. Called when the catalog loads and for every new pool
     * connection, so it should return a cached key.
     *
     * @param catalogName          the catalog name
     * @param catalogConfiguration the catalog configuration
     * @return the private key
     */
    PrivateKey getPrivateKey(String catalogName, Map<String, String> catalogConfiguration);
}
