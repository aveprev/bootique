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
import java.time.Duration;
import java.util.concurrent.*;

/**
 * Timeout-aware InputStream wrapper using Java 21 virtual threads with CompletableFuture.
 * Provides structured concurrency-like timeout semantics without requiring preview features.
 * <p>
 * Uses virtual threads with {@link CompletableFuture#orTimeout(long, TimeUnit)} for
 * clean timeout enforcement. This provides similar benefits to StructuredTaskScope but
 * uses stable Java 21 APIs.
 * <p>
 * Virtual threads make this approach very lightweight with minimal resource overhead
 * compared to platform threads.
 *
 * @since 4.0
 */
class StructuredConcurrencyStdinInputStream extends FilterInputStream {

    private final long timeoutMillis;
    private final ExecutorService executor;
    private volatile boolean closed = false;

    /**
     * Creates a timeout-aware input stream wrapper using virtual threads and CompletableFuture.
     *
     * @param in            the underlying input stream
     * @param timeoutMillis read timeout in milliseconds
     */
    public StructuredConcurrencyStdinInputStream(InputStream in, long timeoutMillis) {
        super(in);
        this.timeoutMillis = timeoutMillis;
        // Virtual threads are very lightweight - safe to create per stream
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    @Override
    public int read() throws IOException {
        byte[] b = new byte[1];
        int result = read(b, 0, 1);
        return result == -1 ? -1 : (b[0] & 0xFF);
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        if (closed) {
            throw new IOException("Stream closed");
        }

        // Create a CompletableFuture for the read operation
        CompletableFuture<Integer> readFuture = CompletableFuture.supplyAsync(
            () -> {
                try {
                    return in.read(b, off, len);
                } catch (IOException e) {
                    throw new CompletionException(e);
                }
            },
            executor
        );

        // Apply timeout using orTimeout (Java 9+)
        readFuture = readFuture.orTimeout(timeoutMillis, TimeUnit.MILLISECONDS);

        try {
            Integer bytesRead = readFuture.join();
            return bytesRead != null ? bytesRead : -1;
        } catch (CompletionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof TimeoutException) {
                throw new SocketTimeoutException("Read timeout after " + timeoutMillis + "ms");
            } else if (cause instanceof IOException) {
                throw (IOException) cause;
            }
            throw new IOException("Read failed", cause);
        } catch (CancellationException e) {
            throw new SocketTimeoutException("Read timeout after " + timeoutMillis + "ms");
        }
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            executor.close(); // Java 19+ AutoCloseable
            super.close();
        }
    }

    @Override
    public int available() throws IOException {
        return in.available();
    }
}
