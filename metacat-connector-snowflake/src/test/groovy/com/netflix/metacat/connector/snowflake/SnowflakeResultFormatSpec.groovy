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

import spock.lang.Specification
import spock.lang.Unroll

/**
 * Tests for the Snowflake result format default.
 *
 * @author louiss
 */
class SnowflakeResultFormatSpec extends Specification {
    @Unroll
    def "result format is defaulted to JSON when #description"() {
        expect:
        SnowflakeConnectorModule.withDefaultResultFormat(config)
            .get('javax.jdo.option.connectionProperties') == expected

        where:
        description                     | config                                                                  | expected
        'nothing is set'                | ['javax.jdo.option.url': 'jdbc:snowflake://x/?db=DSE']                  | 'JDBC_QUERY_RESULT_FORMAT=JSON'
        'other properties are set'      | ['javax.jdo.option.connectionProperties': 'warehouse=wh']               | 'warehouse=wh;JDBC_QUERY_RESULT_FORMAT=JSON'
        'the url sets it'               | ['javax.jdo.option.url': 'jdbc:snowflake://x/?jdbc_query_result_format=ARROW'] | null
        'connection properties set it'  | ['javax.jdo.option.connectionProperties': 'JDBC_QUERY_RESULT_FORMAT=ARROW'] | 'JDBC_QUERY_RESULT_FORMAT=ARROW'
    }
}
