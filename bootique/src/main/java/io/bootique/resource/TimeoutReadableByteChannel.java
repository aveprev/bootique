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
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.ReadableByteChannel;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Timeout-aware wrapper for ReadableByteChannel using scheduled thread interruption.
 * Implements the decorator pattern to add timeout semantics to any ReadableByteChannel.
 * <p>
 * This decorator uses a shared ScheduledExecutorService to schedule timeout enforcement
 * via thread interruption. When a timeout occurs during a read operation, the reading
 * thread is interrupted, causing the blocking read to throw an exception.
 * <p>
 * This approach works with standard NIO channels and doesn't require virtual threads or
 * other Java 21+ features, making it more portable while still providing efficient timeout
 * enforcement.
 *
 * @since 4.0
 */
class TimeoutReadableByteChannel implements ReadableByteChannel {

    // Shared scheduler for all timeout operations to minimize resource overhead
    private static final ScheduledExecutorService TIMEOUT_SCHEDULER =
        Executors.newScheduledThreadPool(1, r -> {
            Thread t = new Thread(r, "stdin-timeout-scheduler");
            t.setDaemon(true);
            return t;
        });

    private final ReadableByteChannel delegate;
    private final long timeoutMillis;
    private volatile boolean open = true;

    /**
     * Creates a timeout-aware channel decorator.
     *
     * @param delegate      the underlying channel to wrap
     * @param timeoutMillis read timeout in milliseconds
     */
    public TimeoutReadableByteChannel(ReadableByteChannel delegate, long timeoutMillis) {
        this.delegate = delegate;
        this.timeoutMillis = timeoutMillis;
    }

    @Override
    public int read(ByteBuffer dst) throws IOException {
        if (!open) {
            throw new IOException("Channel closed");
        }

        Thread currentThread = Thread.currentThread();
        AtomicBoolean completed = new AtomicBoolean(false);
        boolean wasInterrupted = Thread.interrupted(); // Clear and save interrupt status

        // Schedule timeout task
        ScheduledFuture<?> timeoutTask = TIMEOUT_SCHEDULER.schedule(() -> {
            if (!completed.get()) {
                currentThread.interrupt();
            }
        }, timeoutMillis, TimeUnit.MILLISECONDS);

        try {
            int bytesRead = delegate.read(dst);
            completed.set(true);
            timeoutTask.cancel(false);

            // Restore interrupt status if it was set before
            if (wasInterrupted) {
                currentThread.interrupt();
            }

            return bytesRead;
        } catch (IOException e) {
            completed.set(true);
            timeoutTask.cancel(false);

            // Check if IOException was due to interruption (timeout)
            if (Thread.interrupted()) {
                throw new SocketTimeoutException("Read timeout after " + timeoutMillis + "ms");
            }

            // Restore interrupt status if it was set before
            if (wasInterrupted) {
                currentThread.interrupt();
            }

            throw e;
        }
    }

    @Override
    public boolean isOpen() {
        return open && delegate.isOpen();
    }

    @Override
    public void close() throws IOException {
        open = false;
        delegate.close();
    }
}
