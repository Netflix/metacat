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

import com.google.common.collect.Lists;
import com.netflix.metacat.common.server.connectors.ConnectorContext;
import com.netflix.metacat.common.server.connectors.DefaultConnectorFactory;
import lombok.NonNull;

import javax.annotation.Nonnull;

/**
 * Connector Factory for Snowflake.
 *
 * @author amajumdar
 * @since 1.2.0
 */
class SnowflakeConnectorFactory extends DefaultConnectorFactory {

    /**
     * Constructor.
     *
     * @param connectorContext The connector context
     */
    SnowflakeConnectorFactory(@Nonnull @NonNull final ConnectorContext connectorContext) {
        super(connectorContext.getCatalogName(), connectorContext.getCatalogShardName(),
            Lists.newArrayList(new SnowflakeConnectorModule(connectorContext)));
    }
}
