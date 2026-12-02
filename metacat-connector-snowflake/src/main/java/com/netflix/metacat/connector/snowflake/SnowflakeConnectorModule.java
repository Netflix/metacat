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

import com.google.common.annotations.VisibleForTesting;
import com.google.inject.AbstractModule;
import com.google.inject.Scopes;
import com.netflix.metacat.common.server.connectors.ConnectorContext;
import com.netflix.metacat.common.server.connectors.ConnectorDatabaseService;
import com.netflix.metacat.common.server.connectors.ConnectorPartitionService;
import com.netflix.metacat.common.server.connectors.ConnectorTableService;
import com.netflix.metacat.common.server.connectors.ConnectorUtils;
import com.netflix.metacat.common.server.connectors.SnowflakePrivateKeyProvider;
import com.netflix.metacat.common.server.util.DataSourceManager;
import com.netflix.metacat.connector.jdbc.JdbcExceptionMapper;
import com.netflix.metacat.connector.jdbc.JdbcTypeConverter;
import com.netflix.metacat.connector.jdbc.services.JdbcConnectorDatabaseService;
import com.netflix.metacat.connector.jdbc.services.JdbcConnectorPartitionService;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.tomcat.jdbc.pool.DataSourceProxy;
import org.apache.tomcat.jdbc.pool.PoolConfiguration;

import javax.annotation.Nonnull;
import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Guice module for the Snowflake Connector.
 *
 * @author amajumdar
 * @since 1.2.0
 */
@Slf4j
public class SnowflakeConnectorModule extends AbstractModule {
    static final String RESULT_FORMAT = "JDBC_QUERY_RESULT_FORMAT";
    static final String RESULT_FORMAT_JSON = RESULT_FORMAT + "=JSON";

    private final ConnectorContext connectorContext;
    private final String catalogShardName;
    private final Map<String, String> configuration;

    /**
     * Constructor.
     *
     * @param connectorContext The connector context
     */
    public SnowflakeConnectorModule(@Nonnull @NonNull final ConnectorContext connectorContext) {
        this.connectorContext = connectorContext;
        this.catalogShardName = connectorContext.getCatalogShardName();
        this.configuration = connectorContext.getConfiguration();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    protected void configure() {
        this.bind(DataSource.class).toInstance(createDataSource());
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

    @VisibleForTesting
    DataSource createDataSource() {
        final Map<String, String> dataSourceConfiguration = withDefaultResultFormat(this.configuration);
        if (!isKeyPairAuth(this.configuration)) {
            return DataSourceManager.get()
                .load(this.catalogShardName, dataSourceConfiguration).get(this.catalogShardName);
        }

        final String catalogName = this.connectorContext.getCatalogName();
        final SnowflakePrivateKeyProvider provider = this.connectorContext.getApplicationContext()
            .getBeanProvider(SnowflakePrivateKeyProvider.class).getIfAvailable();
        if (provider == null) {
            throw new IllegalStateException(String.format(
                "Catalog '%s' uses %s=%s but no SnowflakePrivateKeyProvider bean is configured",
                catalogName, SnowflakeConfigConstants.AUTH_MODE, SnowflakeConfigConstants.AUTH_MODE_KEY_PAIR));
        }

        final Map<String, String> keyPairConfiguration = withoutPassword(catalogName, dataSourceConfiguration);

        // Fail the catalog load rather than the first query.
        SnowflakeKeyPairDataSource.checkKey(catalogName, provider.getPrivateKey(catalogName, keyPairConfiguration));

        log.info("Using Snowflake key-pair authentication for catalog {}", catalogName);
        final DataSource dataSource = DataSourceManager.get()
            .load(this.catalogShardName, keyPairConfiguration,
                pool -> configureKeyPairAuth(catalogName, keyPairConfiguration, provider, pool))
            .get(this.catalogShardName);
        checkKeyPairDataSource(catalogName, dataSource);
        return dataSource;
    }

    @VisibleForTesting
    static boolean isKeyPairAuth(final Map<String, String> configuration) {
        final String mode = configuration
            .getOrDefault(SnowflakeConfigConstants.AUTH_MODE, SnowflakeConfigConstants.AUTH_MODE_PASSWORD)
            .trim().toLowerCase(Locale.ROOT);
        switch (mode) {
            case SnowflakeConfigConstants.AUTH_MODE_KEY_PAIR:
                return true;
            case SnowflakeConfigConstants.AUTH_MODE_PASSWORD:
                return false;
            default:
                throw new IllegalArgumentException(String.format(
                    "Unsupported %s '%s'. Expected '%s' or '%s'", SnowflakeConfigConstants.AUTH_MODE, mode,
                    SnowflakeConfigConstants.AUTH_MODE_PASSWORD, SnowflakeConfigConstants.AUTH_MODE_KEY_PAIR));
        }
    }

    // Arrow results (the driver default) need --add-opens=java.base/java.nio=ALL-UNNAMED on JDK 17.
    @VisibleForTesting
    static Map<String, String> withDefaultResultFormat(final Map<String, String> configuration) {
        final String url = configuration.getOrDefault(SnowflakeConfigConstants.JDO_URL, "");
        final String connectionProperties =
            configuration.getOrDefault(SnowflakeConfigConstants.JDO_CONNECTION_PROPERTIES, "");
        if (url.toUpperCase(Locale.ROOT).contains(RESULT_FORMAT)
            || connectionProperties.toUpperCase(Locale.ROOT).contains(RESULT_FORMAT)) {
            return configuration;
        }
        final Map<String, String> result = new HashMap<>(configuration);
        result.put(SnowflakeConfigConstants.JDO_CONNECTION_PROPERTIES, connectionProperties.trim().isEmpty()
            ? RESULT_FORMAT_JSON
            : connectionProperties + ";" + RESULT_FORMAT_JSON);
        return result;
    }

    @VisibleForTesting
    static Map<String, String> withoutPassword(final String catalogName, final Map<String, String> configuration) {
        final Map<String, String> result = new HashMap<>(configuration);
        if (result.remove(SnowflakeConfigConstants.JDO_PASSWORD) != null) {
            log.warn("Ignoring {} for catalog {}, which uses Snowflake key-pair authentication",
                SnowflakeConfigConstants.JDO_PASSWORD, catalogName);
        }
        return result;
    }

    @VisibleForTesting
    static void configureKeyPairAuth(
        final String catalogName,
        final Map<String, String> catalogConfiguration,
        final SnowflakePrivateKeyProvider provider,
        final PoolConfiguration poolConfiguration
    ) {
        try {
            poolConfiguration.setDataSource(new SnowflakeKeyPairDataSource(
                catalogName,
                catalogConfiguration,
                provider,
                SnowflakeKeyPairDataSource.loadDriver(poolConfiguration.getDriverClassName(),
                    poolConfiguration.getUrl()),
                poolConfiguration.getUrl(),
                poolConfiguration.getUsername(),
                poolConfiguration.getDbProperties()
            ));
        } catch (SQLException e) {
            throw new IllegalStateException(
                String.format("Unable to configure Snowflake key-pair authentication for catalog '%s'", catalogName),
                e);
        }
        // Without a username and password the pool calls getConnection(), not getConnection(user, password).
        poolConfiguration.setUsername(null);
        poolConfiguration.setPassword(null);
        poolConfiguration.getDbProperties().remove(SnowflakeKeyPairDataSource.PROP_PASSWORD);
    }

    // DataSourceManager returns an existing pool with the same name without applying the customizer.
    @VisibleForTesting
    static void checkKeyPairDataSource(final String catalogName, final DataSource dataSource) {
        if (!(dataSource instanceof DataSourceProxy)
            || !(((DataSourceProxy) dataSource).getPoolProperties().getDataSource()
            instanceof SnowflakeKeyPairDataSource)) {
            throw new IllegalStateException(String.format(
                "The data source for catalog '%s' is not configured for Snowflake key-pair authentication",
                catalogName));
        }
    }
}
