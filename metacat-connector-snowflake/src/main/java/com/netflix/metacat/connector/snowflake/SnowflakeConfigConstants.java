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
package com.netflix.metacat.connector.snowflake;

/**
 * Catalog configuration keys for the Snowflake connector.
 *
 * @author louiss
 */
public final class SnowflakeConfigConstants {
    /**
     * Snowflake authentication mode: {@link #AUTH_MODE_PASSWORD} (default) or {@link #AUTH_MODE_KEY_PAIR}.
     */
    public static final String AUTH_MODE = "snowflake.auth.mode";

    /**
     * Password authentication.
     */
    public static final String AUTH_MODE_PASSWORD = "password";

    /**
     * Key-pair authentication with a key from a
     * {@link com.netflix.metacat.common.server.connectors.SnowflakePrivateKeyProvider}.
     */
    public static final String AUTH_MODE_KEY_PAIR = "key-pair";

    /**
     * JDBC url.
     */
    public static final String JDO_URL = "javax.jdo.option.url";

    /**
     * JDBC password.
     */
    public static final String JDO_PASSWORD = "javax.jdo.option.password";

    /**
     * JDBC driver connection properties.
     */
    public static final String JDO_CONNECTION_PROPERTIES = "javax.jdo.option.connectionProperties";

    private SnowflakeConfigConstants() {
    }
}
