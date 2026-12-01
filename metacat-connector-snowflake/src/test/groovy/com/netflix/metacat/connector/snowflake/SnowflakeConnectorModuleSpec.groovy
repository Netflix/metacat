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

import com.netflix.metacat.common.server.connectors.ConnectorContext
import com.netflix.metacat.common.server.connectors.SnowflakePrivateKeyProvider
import com.netflix.metacat.common.server.util.DataSourceManager
import org.springframework.beans.factory.ObjectProvider
import org.springframework.context.ApplicationContext
import spock.lang.Shared
import spock.lang.Specification
import spock.lang.Unroll

import java.security.KeyPairGenerator
import java.security.PrivateKey
import java.sql.Connection

/**
 * Tests for SnowflakeConnectorModule key-pair wiring.
 *
 * @author louiss
 */
class SnowflakeConnectorModuleSpec extends Specification {
    @Shared
    def key = KeyPairGenerator.getInstance('RSA').with { initialize(2048); generateKeyPair() }.private
    def provider = Mock(SnowflakePrivateKeyProvider)
    def objectProvider = Mock(ObjectProvider)
    def applicationContext = Mock(ApplicationContext) {
        getBeanProvider(SnowflakePrivateKeyProvider) >> objectProvider
    }
    def pools = []

    def setup() {
        RecordingDriver.CONNECTS.clear()
        RecordingDriver.connectionFactory = { Mock(Connection) }
    }

    def cleanup() {
        pools*.close()
    }

    def module(Map<String, String> config, String shard = "sf-${UUID.randomUUID()}") {
        new SnowflakeConnectorModule(ConnectorContext.builder()
            .catalogName('sf')
            .catalogShardName(shard)
            .connectorType('snowflake')
            .applicationContext(applicationContext)
            .configuration(config)
            .build())
    }

    def createPool(Map<String, String> config, String shard = "sf-${UUID.randomUUID()}") {
        def ds = module(config, shard).createDataSource() as org.apache.tomcat.jdbc.pool.DataSource
        pools << ds
        ds
    }

    def keyPairConfig() {
        [
            'snowflake.auth.mode'                  : 'key-pair',
            'javax.jdo.option.driverClassName'     : RecordingDriver.name,
            'javax.jdo.option.url'                 : 'jdbc:recording:snowflake/?db=DSE',
            'javax.jdo.option.username'            : 'svc',
            'javax.jdo.option.password'            : 'secret',
            'javax.jdo.option.connectionProperties': 'warehouse=wh',
            'javax.jdo.option.initialSize'         : '3',
        ]
    }

    def "key-pair pool connections use the provider key and never a password"() {
        given:
        objectProvider.getIfAvailable() >> provider
        provider.getPrivateKey('sf', _) >> key

        when:
        def ds = createPool(keyPairConfig())

        then: 'the initial connections are opened through the key-pair data source'
        ds.poolProperties.password == null
        ds.poolProperties.username == null
        !ds.poolProperties.dbProperties.containsKey('password')
        ds.poolProperties.dataSource instanceof SnowflakeKeyPairDataSource
        RecordingDriver.CONNECTS.size() == 3
        RecordingDriver.CONNECTS.every { !it.containsKey('password') && it.get('privateKey').is(key) }
        def sent = RecordingDriver.CONNECTS[0]
        sent.get('privateKey').is(key)
        sent.keySet() as Set == ['privateKey', 'user', 'authenticator', 'warehouse', 'JDBC_QUERY_RESULT_FORMAT'] as Set
        sent.getProperty('authenticator') == 'SNOWFLAKE_JWT'
        sent.getProperty('JDBC_QUERY_RESULT_FORMAT') == 'JSON'
        sent.getProperty('user') == 'svc'
    }

    def "key-pair mode fails when no provider bean is configured"() {
        given:
        objectProvider.getIfAvailable() >> null

        when:
        module(keyPairConfig()).createDataSource()

        then:
        thrown(IllegalStateException)
    }

    @Unroll
    def "key-pair mode fails catalog load when the initial key fetch #description"() {
        given:
        objectProvider.getIfAvailable() >> provider
        provider.getPrivateKey(_, _) >> behavior

        when:
        module(keyPairConfig()).createDataSource()

        then:
        thrown(RuntimeException)
        RecordingDriver.CONNECTS.isEmpty()

        where:
        description             | behavior
        'returns null'          | { null }
        'throws'                | { throw new IllegalStateException('snowball down') }
        'returns a non-RSA key' | { Mock(PrivateKey) }
    }

    @Unroll
    def "key-pair mode fails catalog load when #description"() {
        given:
        objectProvider.getIfAvailable() >> provider
        provider.getPrivateKey(_, _) >> key

        when:
        module(keyPairConfig() + override).createDataSource()

        then:
        def e = thrown(RuntimeException)
        e.cause instanceof IllegalArgumentException
        RecordingDriver.CONNECTS.isEmpty()

        where:
        description                                  | override
        'the url carries a password'                 | ['javax.jdo.option.url': 'jdbc:recording:snowflake/?password=x']
        'the url carries an encoded passcode'        | ['javax.jdo.option.url': 'jdbc:recording:snowflake/?pass%63ode=1']
        'connection properties carry a password'     | ['javax.jdo.option.connectionProperties': 'warehouse=wh;PASSWORD=x']
        'connection properties carry an authenticator' | ['javax.jdo.option.connectionProperties': 'authenticator=oauth']
        'connection properties carry a folded name'  | ['javax.jdo.option.connectionProperties': 'pa\\u017Fsword=x']
    }

    def "the provider never sees the password"() {
        given:
        objectProvider.getIfAvailable() >> provider
        Map<String, String> seen = null

        when:
        createPool(keyPairConfig())

        then:
        (1.._) * provider.getPrivateKey('sf', _) >> { name, Map<String, String> config -> seen = config; key }
        seen != null
        !seen.containsKey('javax.jdo.option.password')
    }

    def "key-pair mode rejects an existing password pool with the same name"() {
        given:
        objectProvider.getIfAvailable() >> provider
        provider.getPrivateKey(_, _) >> key
        def shard = "sf-${UUID.randomUUID()}"
        createPool(keyPairConfig() + ['snowflake.auth.mode': 'password'], shard)
        RecordingDriver.CONNECTS.clear()

        when:
        module(keyPairConfig(), shard).createDataSource()

        then:
        thrown(IllegalStateException)
    }

    def "unknown auth modes are rejected"() {
        when:
        module(keyPairConfig() + ['snowflake.auth.mode': 'keypair']).createDataSource()

        then:
        thrown(IllegalArgumentException)
    }

    def "password mode still uses the configured password"() {
        when:
        def ds = createPool(keyPairConfig() + ['snowflake.auth.mode': 'password'])

        then:
        0 * applicationContext.getBeanProvider(_)
        ds.poolProperties.dataSource == null
        RecordingDriver.CONNECTS[0].getProperty('password') == 'secret'
        RecordingDriver.CONNECTS[0].getProperty('JDBC_QUERY_RESULT_FORMAT') == 'JSON'
    }

    def "withoutPassword strips only the password"() {
        expect:
        SnowflakeConnectorModule.withoutPassword('sf', ['javax.jdo.option.password': 'p', 'a': 'b']) == ['a': 'b']
    }
}
