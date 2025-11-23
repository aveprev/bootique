/*
 * Licensed to ObjectStyle LLC under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ObjectStyle LLC licenses
 * this file to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.bootique.resource;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.net.URLConnection;
import java.nio.channels.Channels;
import java.nio.channels.ReadableByteChannel;

/**
 * URLConnection implementation for the "stdin:" protocol using NIO decorator pattern for timeout support.
 * Provides access to {@link System#in} as a configuration source, with format detection based on
 * the URL format specification (e.g., "stdin:json" or "stdin:yaml").
 * <p>
 * This implementation uses the decorator pattern with {@link TimeoutReadableByteChannel} to wrap
 * a standard NIO {@link ReadableByteChannel} with timeout enforcement via scheduled thread interruption.
 * This approach works with Java 8+ and doesn't require virtual threads, making it more portable.
 * The timeout can be configured via {@link #setConnectTimeout(int)} or defaults to 30 seconds.
 * <p>
 * This connection validates that stdin is available (piped) before attempting to read,
 * preventing blocking on interactive terminals.
 *
 * @since 4.0
 */
class StdinURLConnection extends URLConnection {

    private static final String STDIN_PROTOCOL = "stdin";
    private static final int DEFAULT_TIMEOUT_MS = 30000; // 30 seconds
    private static final String TIMEOUT_PROPERTY = "bootique.config.stdin.timeout";

    private String format;

    protected StdinURLConnection(URL url) {
        super(url);
        parseFormat(url);
        configureTimeout();
    }

    private void parseFormat(URL url) {
        String urlString = url.toString();
        if (!urlString.startsWith(STDIN_PROTOCOL + ":")) {
            throw new IllegalArgumentException("Invalid stdin URL format: " + urlString +
                    ". Expected format: stdin:json or stdin:yaml");
        }

        // Extract format from "stdin:format"
        this.format = urlString.substring((STDIN_PROTOCOL + ":").length());

        if (format.isEmpty() || (!format.equals("json") && !format.equals("yaml") && !format.equals("yml"))) {
            throw new IllegalArgumentException("Invalid stdin format: " + format +
                    ". Supported formats: json, yaml, yml");
        }
    }

    private void configureTimeout() {
        // Check for system property configuration
        String timeoutProp = System.getProperty(TIMEOUT_PROPERTY);
        if (timeoutProp != null) {
            try {
                int timeout = Integer.parseInt(timeoutProp);
                setConnectTimeout(timeout);
                return;
            } catch (NumberFormatException e) {
                // Ignore and use default
            }
        }

        // Use default timeout if not already set
        if (getConnectTimeout() == 0) {
            setConnectTimeout(DEFAULT_TIMEOUT_MS);
        }
    }

    @Override
    public void connect() throws IOException {
        if (connected) {
            return;
        }

        // Check if stdin is available (piped) to avoid blocking
        int available = System.in.available();
        if (available <= 0) {
            throw new IOException("No data available on stdin. " +
                    "The stdin: protocol requires input to be piped. " +
                    "Example: cat config.json | java -jar app.jar --config=stdin:json");
        }

        connected = true;
    }

    @Override
    public InputStream getInputStream() throws IOException {
        if (!connected) {
            connect();
        }

        // Get configured timeout
        int timeout = getConnectTimeout();

        // Convert stdin to NIO channel and wrap with timeout decorator
        ReadableByteChannel stdinChannel = Channels.newChannel(System.in);
        ReadableByteChannel timedChannel = new TimeoutReadableByteChannel(stdinChannel, timeout);

        // Convert back to InputStream
        return Channels.newInputStream(timedChannel);
    }

    @Override
    public String getContentType() {
        // Map format to MIME type for proper parser selection
        return switch (format) {
            case "json" -> "application/json";
            case "yaml", "yml" -> "application/x-yaml";
            default -> "application/octet-stream";
        };
    }
}
