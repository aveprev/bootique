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
import java.util.concurrent.*;

/**
 * Timeout-aware InputStream wrapper using Java 21 virtual threads.
 * Provides non-blocking timeout semantics for blocking stdin reads.
 * <p>
 * Virtual threads are very lightweight, allowing timeout enforcement
 * without significant resource overhead. Each read operation is executed
 * in a virtual thread with a timeout enforced via {@link Future#get(long, TimeUnit)}.
 *
 * @since 4.0
 */
class VirtualThreadTimeoutInputStream extends FilterInputStream {

    private final long timeoutMillis;
    private final ExecutorService executor;
    private volatile boolean closed = false;

    /**
     * Creates a timeout-aware input stream wrapper.
     *
     * @param in            the underlying input stream
     * @param timeoutMillis read timeout in milliseconds
     */
    public VirtualThreadTimeoutInputStream(InputStream in, long timeoutMillis) {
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

        Future<Integer> readFuture = executor.submit(() -> in.read(b, off, len));

        try {
            Integer bytesRead = readFuture.get(timeoutMillis, TimeUnit.MILLISECONDS);
            return bytesRead != null ? bytesRead : -1;
        } catch (TimeoutException e) {
            readFuture.cancel(true);
            throw new SocketTimeoutException("Read timeout after " + timeoutMillis + "ms");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof IOException) {
                throw (IOException) cause;
            }
            throw new IOException("Read failed", cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Read interrupted", e);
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
