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
package com.netflix.metacat.connector.snowflake

import java.sql.Connection
import java.sql.Driver
import java.sql.DriverPropertyInfo
import java.sql.SQLFeatureNotSupportedException
import java.util.logging.Logger

/**
 * Test JDBC driver that records the properties of every connect call.
 */
class RecordingDriver implements Driver {
    static final List<Properties> CONNECTS = Collections.synchronizedList([])
    static Closure<Connection> connectionFactory = { null }

    @Override
    Connection connect(String url, Properties info) {
        if (!acceptsURL(url)) {
            return null
        }
        CONNECTS << info
        return connectionFactory.call()
    }

    @Override
    boolean acceptsURL(String url) { url?.startsWith('jdbc:recording:') }

    @Override
    DriverPropertyInfo[] getPropertyInfo(String url, Properties info) { new DriverPropertyInfo[0] }

    @Override
    int getMajorVersion() { 1 }

    @Override
    int getMinorVersion() { 0 }

    @Override
    boolean jdbcCompliant() { false }

    @Override
    Logger getParentLogger() { throw new SQLFeatureNotSupportedException() }
}
