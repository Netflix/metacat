/*
 *
 * Copyright 2018 Netflix, Inc.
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

import com.google.inject.AbstractModule;
import com.google.inject.Scopes;
import com.netflix.metacat.common.server.connectors.ConnectorDatabaseService;
import com.netflix.metacat.common.server.connectors.ConnectorPartitionService;
import com.netflix.metacat.common.server.connectors.ConnectorTableService;
import com.netflix.metacat.common.server.connectors.ConnectorUtils;
import com.netflix.metacat.common.server.util.DataSourceManager;
import com.netflix.metacat.connector.jdbc.JdbcExceptionMapper;
import com.netflix.metacat.connector.jdbc.JdbcTypeConverter;
import com.netflix.metacat.connector.jdbc.services.JdbcConnectorDatabaseService;
import com.netflix.metacat.connector.jdbc.services.JdbcConnectorPartitionService;

import com.google.common.annotations.VisibleForTesting;

import javax.sql.DataSource;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Guice module for the Snowflake Connector.
 *
 * @author amajumdar
 * @since 1.2.0
 */
public class SnowflakeConnectorModule extends AbstractModule {
    static final String JDO_URL = "javax.jdo.option.url";
    static final String JDO_CONNECTION_PROPERTIES = "javax.jdo.option.connectionProperties";
    static final String RESULT_FORMAT = "JDBC_QUERY_RESULT_FORMAT";
    static final String RESULT_FORMAT_JSON = RESULT_FORMAT + "=JSON";

    private final String catalogShardName;
    private final Map<String, String> configuration;

    /**
     * Constructor.
     *
     * @param catalogShardName unique catalog shard name
     * @param configuration    connector configuration
     *
     */
    public SnowflakeConnectorModule(
        final String catalogShardName,
        final Map<String, String> configuration
    ) {
        this.catalogShardName = catalogShardName;
        this.configuration = configuration;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    protected void configure() {
        this.bind(DataSource.class).toInstance(DataSourceManager.get()
            .load(this.catalogShardName, withDefaultResultFormat(this.configuration)).get(this.catalogShardName));
        this.bind(JdbcTypeConverter.class).to(SnowflakeTypeConverter.class).in(Scopes.SINGLETON);
        this.bind(JdbcExceptionMapper.class).to(SnowflakeExceptionMapper.class).in(Scopes.SINGLETON);
        this.bind(ConnectorDatabaseService.class)
            .to(ConnectorUtils.getDatabaseServiceClass(this.configuration, JdbcConnectorDatabaseService.class))
            .in(Scopes.SINGLETON);
        this.bind(ConnectorTableService.class)
            .to(ConnectorUtils.getTableServiceClass(this.configuration, SnowflakeConnectorTableService.class))
            .in(Scopes.SINGLETON);
        this.bind(ConnectorPartitionService.class)
            .to(ConnectorUtils.getPartitionServiceClass(this.configuration, JdbcConnectorPartitionService.class))
            .in(Scopes.SINGLETON);
    }

    /**
     * Defaults the Snowflake result format to JSON unless the catalog sets it in the url or connection properties.
     *
     * <p>Newer Snowflake JDBC drivers default to Arrow result sets, which need
     * {@code --add-opens=java.base/java.nio=ALL-UNNAMED} on JDK 17. JSON keeps the result format the 3.4.2 driver
     * used.
     *
     * @param configuration catalog configuration
     * @return configuration with the result format defaulted
     */
    @VisibleForTesting
    static Map<String, String> withDefaultResultFormat(final Map<String, String> configuration) {
        final String url = configuration.getOrDefault(JDO_URL, "");
        final String connectionProperties = configuration.getOrDefault(JDO_CONNECTION_PROPERTIES, "");
        if (url.toUpperCase(Locale.ROOT).contains(RESULT_FORMAT)
            || connectionProperties.toUpperCase(Locale.ROOT).contains(RESULT_FORMAT)) {
            return configuration;
        }
        final Map<String, String> result = new HashMap<>(configuration);
        result.put(JDO_CONNECTION_PROPERTIES, connectionProperties.trim().isEmpty()
            ? RESULT_FORMAT_JSON
            : connectionProperties + ";" + RESULT_FORMAT_JSON);
        return result;
    }
}
