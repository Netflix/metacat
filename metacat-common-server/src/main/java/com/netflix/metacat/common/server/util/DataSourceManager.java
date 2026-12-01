/*
 * Copyright 2016 Netflix, Inc.
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *        http://www.apache.org/licenses/LICENSE-2.0
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

package com.netflix.metacat.common.server.util;

import com.google.common.collect.Maps;
import java.sql.SQLException;
import lombok.extern.slf4j.Slf4j;
import org.apache.tomcat.jdbc.pool.DataSourceFactory;
import org.apache.tomcat.jdbc.pool.DataSourceProxy;
import org.apache.tomcat.jdbc.pool.PoolConfiguration;

import jakarta.annotation.PreDestroy;
import javax.annotation.Nullable;
import javax.management.ObjectName;
import javax.sql.DataSource;
import java.util.Iterator;
import java.util.Map;
import java.util.Properties;
import java.util.function.Consumer;

/**
 * Data source manager.
 */
@Slf4j
public final class DataSourceManager {

    private static final String JDO_PREFIX = "javax.jdo.option.";
    private static DataSourceManager instance = new DataSourceManager();
    private Map<String, DataSource> dataSources = Maps.newConcurrentMap();

    private DataSourceManager() {
    }

    /**
     * This method has been provided so that it can be used in the connectors. We could have injected into the plugins.
     *
     * @return DataSourceManager
     */
    public static DataSourceManager get() {
        return instance;
    }

    /**
     * Initialize a data source and store it.
     *
     * @param name catalog name
     * @param properties  properties
     * @return DataSourceManager
     */
    public DataSourceManager load(final String name, final Map<String, String> properties) {
        return load(name, properties, null);
    }

    /**
     * Initialize a data source and store it.
     *
     * @param name       catalog name
     * @param properties properties
     * @param customizer applied to the pool configuration before the pool is created. May be null.
     * @return DataSourceManager
     */
    public DataSourceManager load(
        final String name,
        final Map<String, String> properties,
        @Nullable final Consumer<PoolConfiguration> customizer
    ) {
        if (dataSources.get(name) == null) {
            createDataSource(name, properties, customizer);
        }
        return this;
    }

    /**
     * Initialize a data source and store it.
     *
     * @param catalogName catalog name
     * @param properties  properties
     * @return DataSourceManager
     */
    public DataSourceManager load(final String catalogName, final Properties properties) {
        if (dataSources.get(catalogName) == null) {
            createDataSource(catalogName, properties, null);
        }
        return this;
    }

    /**
     * Returns the data source loaded for the given catalog.
     *
     * @param name catalog name
     * @return DataSource
     */
    public DataSource get(final String name) {
        return dataSources.get(name);
    }

    /**
     * Refresh the Connection Pool of the data source.
     * @param name of the DataSource whose ConnectionPool has to be refreshed.
     * @throws SQLException if pool cannot be re-created.
     * @return true if success. false otherwise.
     */
    public synchronized boolean refreshConnectionPool(final String name) throws SQLException {
        final DataSource source = dataSources.get(name);
        if (!(source instanceof DataSourceProxy)) {
            return false;
        }

        final DataSourceProxy proxy = (DataSourceProxy) source;
        proxy.close(true);
        proxy.createPool();
        return true;
    }

    private synchronized void createDataSource(
        final String name,
        final Map props,
        @Nullable final Consumer<PoolConfiguration> customizer
    ) {
        if (dataSources.get(name) == null) {
            final Properties dataSourceProperties = new Properties();
            props.forEach((key, value) -> {
                final String prop = String.valueOf(key);
                if (prop.startsWith(JDO_PREFIX)) {
                    dataSourceProperties.put(prop.substring(JDO_PREFIX.length()), value);
                }
            });
            if (!dataSourceProperties.isEmpty()) {
                try {
                    final org.apache.tomcat.jdbc.pool.DataSource dataSource;
                    if (customizer == null) {
                        dataSource = (org.apache.tomcat.jdbc.pool.DataSource)
                            new DataSourceFactory().createDataSource(dataSourceProperties);
                    } else {
                        // DataSourceFactory.createDataSource opens the initial connections immediately.
                        final PoolConfiguration poolConfiguration =
                            DataSourceFactory.parsePoolProperties(dataSourceProperties);
                        customizer.accept(poolConfiguration);
                        dataSource = new org.apache.tomcat.jdbc.pool.DataSource(poolConfiguration);
                        dataSource.createPool();
                    }
                    //
                    // Explicitly registering the datasource with the JMX server bean.
                    //
                    dataSource
                        .preRegister(null, new ObjectName(String.format("jdbc.pool:name=%s", name)));
                    dataSources.put(name, dataSource);
                } catch (Exception e) {
                    throw new RuntimeException(String
                        .format("Failed to load the data source for catalog %s with error [%s]", name,
                            e.getMessage()), e);
                }
            }
        }
    }

    /**
     * Closes all the data sources stored in the manager.
     */
    @PreDestroy
    public void close() {
        final Iterator<DataSource> iter = dataSources.values().iterator();
        while (iter.hasNext()) {
            final DataSourceProxy dataSource = (DataSourceProxy) iter.next();
            if (dataSource != null) {
                dataSource.close();
            }
            iter.remove();
        }
    }
}
