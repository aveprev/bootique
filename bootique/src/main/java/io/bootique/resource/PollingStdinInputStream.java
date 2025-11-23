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

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.SocketTimeoutException;

/**
 * Polling-based timeout wrapper for InputStream. Implements timeout semantics by
 * periodically polling data availability and sleeping between checks.
 * <p>
 * This implementation uses a simple polling loop with {@link InputStream#available()}
 * and {@link Thread#sleep(long)} to check for data availability. While less efficient
 * than interrupt-based or selector-based approaches, it's straightforward and doesn't
 * require NIO channels or thread interruption.
 * <p>
 * The polling interval is fixed at 100ms, providing a good balance between responsiveness
 * and CPU usage. The timeout is enforced by tracking elapsed time across poll iterations.
 *
 * @since 4.0
 */
class PollingStdinInputStream extends FilterInputStream {

    private static final long POLL_INTERVAL_MS = 100; // Poll every 100ms
    private final long timeoutMillis;

    /**
     * Creates a polling-based timeout wrapper.
     *
     * @param in            the underlying input stream
     * @param timeoutMillis read timeout in milliseconds
     */
    public PollingStdinInputStream(InputStream in, long timeoutMillis) {
        super(in);
        this.timeoutMillis = timeoutMillis;
    }

    @Override
    public int read() throws IOException {
        waitForData();
        return in.read();
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        waitForData();
        return in.read(b, off, len);
    }

    /**
     * Polls for data availability with timeout enforcement.
     * Sleeps between polls to avoid busy waiting.
     *
     * @throws SocketTimeoutException if timeout is exceeded before data becomes available
     * @throws IOException            if an I/O error occurs
     */
    private void waitForData() throws IOException {
        long startTime = System.currentTimeMillis();

        while (true) {
            // Check if data is available
            int available = in.available();
            if (available > 0) {
                return; // Data is ready
            }

            // Check if we've exceeded the timeout
            long elapsed = System.currentTimeMillis() - startTime;
            if (elapsed >= timeoutMillis) {
                throw new SocketTimeoutException("Read timeout after " + timeoutMillis + "ms (polling approach)");
            }

            // Sleep before next poll, but don't sleep longer than remaining timeout
            long remainingTimeout = timeoutMillis - elapsed;
            long sleepTime = Math.min(POLL_INTERVAL_MS, remainingTimeout);

            try {
                Thread.sleep(sleepTime);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Read interrupted", e);
            }
        }
    }
}
