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

import com.netflix.metacat.common.server.connectors.SnowflakePrivateKeyProvider
import spock.lang.Shared
import spock.lang.Specification
import spock.lang.Unroll

import java.security.KeyPairGenerator
import java.security.PrivateKey
import java.sql.Connection
import java.sql.Driver
import java.sql.SQLException

/**
 * Tests for SnowflakeKeyPairDataSource.
 *
 * @author louiss
 */
class SnowflakeKeyPairDataSourceSpec extends Specification {
    @Shared
    def key = KeyPairGenerator.getInstance('RSA').with { initialize(2048); generateKeyPair() }.private
    def config = ['snowflake.auth.mode': 'key-pair', 'account': '123']
    def provider = Mock(SnowflakePrivateKeyProvider)
    def driver = Mock(Driver)
    def connection = Mock(Connection)

    def dataSource(Properties props = new Properties(), String url = 'jdbc:snowflake://x/?db=DSE') {
        new SnowflakeKeyPairDataSource('sf', config, provider, driver, url, 'svc', props)
    }

    def "fetches the key for every connection and forces JWT"() {
        given:
        def props = new Properties()
        props.setProperty('warehouse', 'wh')
        props.setProperty('JDBC_QUERY_RESULT_FORMAT', 'JSON')
        def ds = dataSource(props)
        Properties sent = null

        when:
        def first = ds.getConnection()
        ds.getConnection()

        then:
        2 * provider.getPrivateKey('sf', config) >> key
        2 * driver.connect('jdbc:snowflake://x/?db=DSE', _) >> { url, Properties p -> sent = p; connection }
        first == connection
        sent.get('privateKey').is(key)
        sent.keySet() as Set == ['privateKey', 'user', 'authenticator', 'warehouse', 'JDBC_QUERY_RESULT_FORMAT'] as Set
        sent.getProperty('authenticator') == 'SNOWFLAKE_JWT'
        sent.getProperty('user') == 'svc'
    }

    @Unroll
    def "rejects connection property '#name'"() {
        given:
        def props = new Properties()
        props.setProperty(name, 'x')

        when:
        dataSource(props)

        then:
        thrown(IllegalArgumentException)

        where:
        name << ['password', 'PASSWORD', ' Password ', 'passcode', 'passcodeInPassword', 'token', 'authenticator',
                 'privateKey', 'private_key_file', 'private_key_base64', 'oauthClientSecret', 'workloadIdentityProvider',
                 'clientRequestMfaToken', 'pa\u017Fsword', 'authent\u0131cator', 'to\u212Aen', 'pa\u00DFword',
                 'pass\tcode']
    }

    def "takes the user from connection properties and rejects conflicting users"() {
        given:
        def props = new Properties()
        props.setProperty('USER', 'svc')

        expect:
        new SnowflakeKeyPairDataSource('sf', config, provider, driver, 'jdbc:snowflake://x', null, props) != null
        new SnowflakeKeyPairDataSource('sf', config, provider, driver, 'jdbc:snowflake://x', 'svc', props) != null

        when:
        new SnowflakeKeyPairDataSource('sf', config, provider, driver, 'jdbc:snowflake://x', 'other', props)

        then:
        thrown(IllegalArgumentException)
    }

    @Unroll
    def "fails closed when the provider #description"() {
        given:
        def ds = dataSource()

        when:
        ds.getConnection()

        then:
        1 * provider.getPrivateKey(_, _) >> behavior
        0 * driver.connect(_, _)
        thrown(SQLException)

        where:
        description             | behavior
        'returns null'          | { null }
        'throws'                | { throw new IllegalStateException('snowball down') }
        'returns a non-RSA key' | { Mock(PrivateKey) }
    }

    @Unroll
    def "rejects a url that sets #param"() {
        when:
        dataSource(new Properties(), "jdbc:snowflake://x/?db=DSE&${param}=x")

        then:
        thrown(IllegalArgumentException)

        where:
        param << ['password', 'PASSWORD', 'authenticator', 'token', 'private_key_file', 'pass%63ode', '%70assword',
                  'pa%C5%BFsword', 'oauth%43lientSecret', 'bad%zzname']
    }

    def "fails when the driver does not accept the url"() {
        when:
        dataSource().getConnection()

        then:
        1 * provider.getPrivateKey(_, _) >> key
        1 * driver.connect(_, _) >> null
        thrown(SQLException)
    }

    def "never allows password authentication"() {
        when:
        dataSource().getConnection('svc', 'secret')

        then:
        0 * provider._
        0 * driver._
        thrown(SQLException)
    }

    def "requires a user"() {
        when:
        new SnowflakeKeyPairDataSource('sf', config, provider, driver, 'jdbc:snowflake://x', null, new Properties())

        then:
        thrown(IllegalArgumentException)
    }

    def "loads a driver by class name"() {
        expect:
        SnowflakeKeyPairDataSource.loadDriver(RecordingDriver.name, 'jdbc:recording:x') instanceof RecordingDriver

        when:
        SnowflakeKeyPairDataSource.loadDriver('com.example.Missing', 'jdbc:recording:x')

        then:
        thrown(SQLException)
    }
}
