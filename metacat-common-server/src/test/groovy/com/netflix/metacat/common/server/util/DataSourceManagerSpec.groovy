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
package com.netflix.metacat.common.server.util

import org.apache.tomcat.jdbc.pool.DataSource
import org.apache.tomcat.jdbc.pool.PoolConfiguration
import spock.lang.Specification

import java.util.function.Consumer

/**
 * Tests for DataSourceManager.
 *
 * @author louiss
 */
class DataSourceManagerSpec extends Specification {
    def props = [
        'javax.jdo.option.url'            : 'jdbc:none:test',
        'javax.jdo.option.driverClassName': 'com.example.UnusedDriver',
        'javax.jdo.option.username'       : 'user',
        'javax.jdo.option.password'       : 'secret',
        'javax.jdo.option.initialSize'    : '0',
        'other.property'                  : 'ignored',
    ]
    def names = []

    def name() {
        def name = "dsm-${UUID.randomUUID()}"
        names << name
        name
    }

    def cleanup() {
        names.each { ((DataSource) DataSourceManager.get().get(it))?.close() }
    }

    def "loads a pool from javax.jdo.option properties without a customizer"() {
        given:
        def name = name()

        when:
        def ds = DataSourceManager.get().load(name, props).get(name) as DataSource

        then:
        ds.poolProperties.url == 'jdbc:none:test'
        ds.poolProperties.username == 'user'
        ds.poolProperties.password == 'secret'
        ds.pool != null
    }

    def "applies the customizer before the pool opens its initial connections"() {
        given:
        def name = name()
        def target = Mock(javax.sql.DataSource)
        Consumer<PoolConfiguration> customizer = { PoolConfiguration config ->
            config.setDataSource(target)
            config.setUsername(null)
            config.setPassword(null)
        }

        when:
        def ds = DataSourceManager.get()
            .load(name, props + ['javax.jdo.option.initialSize': '2'], customizer).get(name) as DataSource

        then: 'both initial connections come from the customized data source'
        2 * target.getConnection() >> { Mock(java.sql.Connection) }
        0 * target.getConnection(_, _)
        ds.poolProperties.password == null
    }

    def "returns the existing pool without applying the customizer"() {
        given:
        def name = name()
        def existing = DataSourceManager.get().load(name, props).get(name)
        def customizer = Mock(Consumer)

        when:
        def ds = DataSourceManager.get().load(name, props, customizer).get(name)

        then:
        ds.is(existing)
        0 * customizer.accept(_)
    }

    def "wraps customizer failures"() {
        when:
        DataSourceManager.get().load(name(), props, { throw new IllegalStateException('boom') } as Consumer)

        then:
        def e = thrown(RuntimeException)
        e.cause instanceof IllegalStateException
    }
}
