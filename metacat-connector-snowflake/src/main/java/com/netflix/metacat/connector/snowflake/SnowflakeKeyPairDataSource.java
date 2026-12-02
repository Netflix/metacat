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
package com.netflix.metacat.connector.snowflake;

import com.google.common.collect.ImmutableSet;
import com.netflix.metacat.common.server.connectors.SnowflakePrivateKeyProvider;
import lombok.NonNull;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.sql.DataSource;
import java.io.PrintWriter;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.PrivateKey;
import java.security.interfaces.RSAPrivateCrtKey;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * Unpooled data source that opens each Snowflake connection with the provider's current private key. Other
 * credentials and authenticators are rejected.
 *
 * @author louiss
 */
public class SnowflakeKeyPairDataSource implements DataSource {
    static final String PROP_USER = "user";
    static final String PROP_PASSWORD = "password";
    static final String PROP_PRIVATE_KEY = "privateKey";
    static final String PROP_AUTHENTICATOR = "authenticator";
    static final String AUTHENTICATOR_JWT = "SNOWFLAKE_JWT";

    // Lower case, since the driver matches property names case-insensitively.
    static final ImmutableSet<String> CREDENTIAL_PROPERTIES = ImmutableSet.of(
        PROP_PASSWORD, "passcode", "passcodeinpassword", "token", "id_token_password", "authenticator",
        "oktausername", "privatekey", "private_key_file", "private_key_base64", "private_key_file_pwd",
        "private_key_pwd", "clientstoretemporarycredential", "clientrequestmfatoken");

    static final ImmutableSet<String> CREDENTIAL_PROPERTY_PREFIXES = ImmutableSet.of("oauth", "workloadidentity");

    private final String catalogName;
    private final Map<String, String> catalogConfiguration;
    private final SnowflakePrivateKeyProvider privateKeyProvider;
    private final Driver driver;
    private final String url;
    private final Properties connectionProperties;
    private PrintWriter logWriter;
    private int loginTimeout;

    /**
     * Constructor.
     *
     * @param catalogName          catalog name
     * @param catalogConfiguration catalog configuration
     * @param privateKeyProvider   private key provider
     * @param driver               JDBC driver
     * @param url                  JDBC url
     * @param user                 Snowflake user. May be null if set in the connection properties.
     * @param connectionProperties driver connection properties
     */
    public SnowflakeKeyPairDataSource(
        @Nonnull @NonNull final String catalogName,
        @Nonnull @NonNull final Map<String, String> catalogConfiguration,
        @Nonnull @NonNull final SnowflakePrivateKeyProvider privateKeyProvider,
        @Nonnull @NonNull final Driver driver,
        @Nonnull @NonNull final String url,
        @Nullable final String user,
        @Nonnull @NonNull final Properties connectionProperties
    ) {
        checkUrl(catalogName, url);
        this.catalogName = catalogName;
        this.catalogConfiguration = Collections.unmodifiableMap(catalogConfiguration);
        this.privateKeyProvider = privateKeyProvider;
        this.driver = driver;
        this.url = url;
        this.connectionProperties = new Properties();
        String resolvedUser = user;
        for (Map.Entry<Object, Object> entry : connectionProperties.entrySet()) {
            final String name = String.valueOf(entry.getKey()).trim();
            if (isDisallowedProperty(name)) {
                throw new IllegalArgumentException(String.format(
                    "Connection property '%s' is not allowed for catalog %s, which uses Snowflake key-pair "
                        + "authentication", name, catalogName));
            }
            if (PROP_USER.equals(name.toLowerCase(Locale.ROOT))) {
                final String value = String.valueOf(entry.getValue());
                if (resolvedUser != null && !resolvedUser.equals(value)) {
                    throw new IllegalArgumentException(String.format(
                        "Conflicting Snowflake users are configured for catalog %s", catalogName));
                }
                resolvedUser = value;
            } else {
                this.connectionProperties.put(name, entry.getValue());
            }
        }
        if (resolvedUser == null) {
            throw new IllegalArgumentException(
                String.format("Snowflake key-pair authentication for catalog %s requires a user", catalogName));
        }
        this.connectionProperties.setProperty(PROP_USER, resolvedUser);
        this.connectionProperties.setProperty(PROP_AUTHENTICATOR, AUTHENTICATOR_JWT);
    }

    // Non-ASCII names are rejected because the driver's case-insensitive matching folds some of them onto ASCII
    // letters (e.g. the long s onto 's').
    static boolean isDisallowedProperty(final String name) {
        final String trimmed = name.trim();
        for (int i = 0; i < trimmed.length(); i++) {
            final char c = trimmed.charAt(i);
            if (c < 0x20 || c > 0x7e) {
                return true;
            }
        }
        final String lower = trimmed.toLowerCase(Locale.ROOT);
        if (CREDENTIAL_PROPERTIES.contains(lower)) {
            return true;
        }
        for (String prefix : CREDENTIAL_PROPERTY_PREFIXES) {
            if (lower.startsWith(prefix)) {
                return true;
            }
        }
        return false;
    }

    // The driver URL-decodes query parameter names and merges them into the connection properties.
    static void checkUrl(final String catalogName, final String url) {
        final int query = url.indexOf('?');
        if (query < 0) {
            return;
        }
        for (String param : url.substring(query + 1).split("&")) {
            final int equals = param.indexOf('=');
            final String rawName = equals < 0 ? param : param.substring(0, equals);
            final String name;
            try {
                name = URLDecoder.decode(rawName, StandardCharsets.UTF_8);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(String.format(
                    "The JDBC url for catalog %s has a parameter name that can't be decoded: '%s'",
                    catalogName, rawName), e);
            }
            if (isDisallowedProperty(name)) {
                throw new IllegalArgumentException(String.format(
                    "The JDBC url for catalog %s sets '%s', which is not allowed with Snowflake key-pair "
                        + "authentication", catalogName, rawName));
            }
        }
    }

    // The driver requires an RSA private key with CRT parameters.
    static PrivateKey checkKey(final String catalogName, @Nullable final PrivateKey privateKey) {
        if (privateKey == null) {
            throw new IllegalStateException(
                String.format("No Snowflake private key is available for catalog %s", catalogName));
        }
        if (!(privateKey instanceof RSAPrivateCrtKey)) {
            throw new IllegalStateException(String.format(
                "The Snowflake private key for catalog %s must be an RSA private key with CRT parameters, not %s",
                catalogName, privateKey.getClass().getName()));
        }
        return privateKey;
    }

    static Driver loadDriver(final String driverClassName, final String url) throws SQLException {
        if (driverClassName == null) {
            return DriverManager.getDriver(url);
        }
        try {
            final ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();
            final ClassLoader classLoader = contextClassLoader != null
                ? contextClassLoader : SnowflakeKeyPairDataSource.class.getClassLoader();
            return (Driver) Class.forName(driverClassName, true, classLoader).getDeclaredConstructor().newInstance();
        } catch (ReflectiveOperationException | ClassCastException e) {
            throw new SQLException(String.format("Unable to load JDBC driver %s", driverClassName), e);
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Connection getConnection() throws SQLException {
        final PrivateKey privateKey;
        try {
            privateKey = checkKey(catalogName, privateKeyProvider.getPrivateKey(catalogName, catalogConfiguration));
        } catch (RuntimeException e) {
            throw new SQLException(
                String.format("Unable to get the Snowflake private key for catalog %s", catalogName), e);
        }
        final Properties properties = new Properties();
        properties.putAll(connectionProperties);
        properties.put(PROP_PRIVATE_KEY, privateKey);
        final Connection connection = driver.connect(url, properties);
        if (connection == null) {
            throw new SQLException(String.format("JDBC driver %s does not accept url %s for catalog %s",
                driver.getClass().getName(), url, catalogName));
        }
        return connection;
    }

    /**
     * Always fails, since key-pair authentication never uses a password.
     *
     * @param username ignored
     * @param password ignored
     * @return never returns
     * @throws SQLException always
     */
    @Override
    public Connection getConnection(final String username, final String password) throws SQLException {
        throw new SQLException(String.format(
            "Password authentication is disabled for catalog %s, which uses Snowflake key-pair authentication",
            catalogName));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public synchronized PrintWriter getLogWriter() {
        return logWriter;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public synchronized void setLogWriter(final PrintWriter out) {
        this.logWriter = out;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public synchronized void setLoginTimeout(final int seconds) {
        this.loginTimeout = seconds;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public synchronized int getLoginTimeout() {
        return loginTimeout;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw new SQLFeatureNotSupportedException("getParentLogger is not supported");
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public <T> T unwrap(final Class<T> iface) throws SQLException {
        if (iface.isInstance(this)) {
            return iface.cast(this);
        }
        throw new SQLException(String.format("%s does not wrap %s", getClass().getName(), iface.getName()));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public boolean isWrapperFor(final Class<?> iface) {
        return iface.isInstance(this);
    }
}
