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

import spock.lang.Shared
import spock.lang.Specification

/**
 * Checks SnowflakeKeyPairDataSource's property checks against the real Snowflake JDBC driver, so a driver upgrade
 * that adds an authentication property, or changes how names are matched, fails here.
 *
 * @author louiss
 */
class SnowflakeDriverCompatibilitySpec extends Specification {
    /** Driver properties that supply a credential or select an authenticator. */
    static final Set<String> CREDENTIAL_PROPERTY_NAMES = [
        'PASSWORD', 'PASSCODE_IN_PASSWORD', 'PASSCODE', 'TOKEN', 'ID_TOKEN_PASSWORD', 'AUTHENTICATOR',
        'OKTA_USERNAME', 'PRIVATE_KEY', 'PRIVATE_KEY_FILE', 'PRIVATE_KEY_BASE64', 'PRIVATE_KEY_FILE_PWD',
        'PRIVATE_KEY_PWD', 'ENABLE_CLIENT_STORE_TEMPORARY_CREDENTIAL', 'ENABLE_CLIENT_REQUEST_MFA_TOKEN',
    ] as Set

    /** Driver properties whose names look sensitive but don't affect Snowflake authentication. */
    static final Set<String> REVIEWED_NON_CREDENTIAL_NAMES = [
        'PROXY_USER', 'PROXY_PASSWORD', 'DISABLE_GCS_DEFAULT_CREDENTIALS', 'USER', 'HTTP_HEADER_CUSTOMIZERS',
        'USER_AGENT_SUFFIX',
    ] as Set

    @Shared
    Class<?> sessionProperty = Class.forName('net.snowflake.client.core.SFSessionProperty')

    List<String> namesOf(Enum<?> property) {
        def keyField = sessionProperty.getDeclaredField('propertyKey')
        def aliasField = sessionProperty.getDeclaredField('aliases')
        keyField.accessible = true
        aliasField.accessible = true
        [keyField.get(property) as String] + ((aliasField.get(property) as String[]) as List)
    }

    boolean isCredential(Enum<?> property) {
        CREDENTIAL_PROPERTY_NAMES.contains(property.name()) || property.name().startsWith('OAUTH_') ||
            property.name().startsWith('WORKLOAD_IDENTITY_')
    }

    Enum<?> lookup(String name) {
        def method = sessionProperty.getDeclaredMethod('lookupByKey', String)
        method.accessible = true
        method.invoke(null, name.toUpperCase(Locale.US)) as Enum<?>
    }

    def "every credential property name and alias in the driver is disallowed"() {
        expect:
        sessionProperty.enumConstants.findAll { isCredential(it) }.every { property ->
            namesOf(property).every { SnowflakeKeyPairDataSource.isDisallowedProperty(it) }
        }
    }

    def "every driver property that looks sensitive has been reviewed"() {
        given:
        def sensitive = ~/.*(PASSWORD|PASSCODE|TOKEN|SECRET|KEY|CREDENTIAL|AUTH|OKTA|IDENTITY|USER).*/

        when:
        def unreviewed = sessionProperty.enumConstants.findAll {
            it.name() ==~ sensitive && !isCredential(it) && !REVIEWED_NON_CREDENTIAL_NAMES.contains(it.name())
        }*.name()

        then:
        unreviewed.isEmpty()
    }

    def "no name the driver resolves to a credential property gets past the check"() {
        given:
        def folds = ['s': ['ſ'], 'i': ['ı', 'İ'], 'k': ['K'], 'ss': ['ß']]
        def variants = sessionProperty.enumConstants.findAll { isCredential(it) }.collectMany { property ->
            namesOf(property).collectMany { name ->
                def lower = name.toLowerCase(Locale.ROOT)
                [name, name.toUpperCase(Locale.ROOT), " ${name} "] + folds.collectMany { ascii, replacements ->
                    lower.contains(ascii) ? replacements.collect { lower.replaceFirst(ascii, it) } : []
                }
            }
        }

        when:
        def resolved = variants.findAll { lookup(it.trim()) != null && isCredential(lookup(it.trim())) }

        then: 'the driver really does fold these names onto credential properties'
        lookup('pa\u017Fsword').name() == 'PASSWORD'
        lookup('to\u212Aen').name() == 'TOKEN'
        resolved.size() > CREDENTIAL_PROPERTY_NAMES.size()

        and: 'none of them is allowed'
        resolved.every { SnowflakeKeyPairDataSource.isDisallowedProperty(it) }
    }

    def "ordinary connection properties are allowed"() {
        expect:
        ['warehouse', 'db', 'role', 'JDBC_QUERY_RESULT_FORMAT', 'tcpKeepAlive', 'networkTimeout', 'proxyHost'].every {
            !SnowflakeKeyPairDataSource.isDisallowedProperty(it)
        }
    }
}
