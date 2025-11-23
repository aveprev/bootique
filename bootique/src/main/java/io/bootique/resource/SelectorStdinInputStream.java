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
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Selector-based timeout wrapper for stdin. Uses a Selector with a pipe bridge
 * to enable timeout semantics on the non-selectable System.in stream.
 * <p>
 * Since {@link System#in} cannot be directly converted to a {@link SelectableChannel},
 * this implementation creates a {@link Pipe} as a bridge. A background thread continuously
 * reads from System.in and writes to the pipe's sink. The main thread uses a {@link Selector}
 * to wait for data on the pipe's source with timeout enforcement.
 * <p>
 * This approach demonstrates proper NIO Selector usage for timeout handling, though it
 * requires more setup than simpler approaches due to the non-selectable nature of System.in.
 * The bridge thread is automatically cleaned up when this stream is closed.
 *
 * @since 4.0
 */
class SelectorStdinInputStream extends InputStream {

    private final Pipe pipe;
    private final Selector selector;
    private final Pipe.SourceChannel source;
    private final Thread bridgeThread;
    private final long timeoutMillis;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    /**
     * Creates a selector-based timeout wrapper for stdin.
     *
     * @param in            the underlying input stream (typically System.in)
     * @param timeoutMillis read timeout in milliseconds
     * @throws IOException if pipe or selector creation fails
     */
    public SelectorStdinInputStream(InputStream in, long timeoutMillis) throws IOException {
        this.timeoutMillis = timeoutMillis;
        this.pipe = Pipe.open();
        this.source = pipe.source();
        this.source.configureBlocking(false);
        this.selector = Selector.open();
        this.source.register(selector, SelectionKey.OP_READ);

        // Start bridge thread to copy System.in to pipe
        Pipe.SinkChannel sink = pipe.sink();
        this.bridgeThread = new Thread(() -> {
            try {
                byte[] buffer = new byte[8192];
                int bytesRead;
                while (!closed.get() && (bytesRead = in.read(buffer)) != -1) {
                    ByteBuffer byteBuffer = ByteBuffer.wrap(buffer, 0, bytesRead);
                    while (byteBuffer.hasRemaining() && !closed.get()) {
                        sink.write(byteBuffer);
                    }
                }
            } catch (IOException e) {
                if (!closed.get()) {
                    // Only log if not intentionally closed
                    System.err.println("Error in stdin bridge thread: " + e.getMessage());
                }
            } finally {
                try {
                    sink.close();
                } catch (IOException e) {
                    // Ignore close errors
                }
            }
        }, "stdin-selector-bridge");
        this.bridgeThread.setDaemon(true);
        this.bridgeThread.start();
    }

    @Override
    public int read() throws IOException {
        byte[] b = new byte[1];
        int result = read(b, 0, 1);
        return result == -1 ? -1 : (b[0] & 0xFF);
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        if (closed.get()) {
            throw new IOException("Stream closed");
        }

        // Wait for data with timeout using Selector
        int readyChannels = selector.select(timeoutMillis);

        if (readyChannels == 0) {
            // Timeout occurred
            throw new SocketTimeoutException("Read timeout after " + timeoutMillis + "ms (selector approach)");
        }

        // Clear selected keys
        selector.selectedKeys().clear();

        // Read from pipe source
        ByteBuffer buffer = ByteBuffer.wrap(b, off, len);
        int bytesRead = source.read(buffer);

        if (bytesRead == -1) {
            // End of stream
            return -1;
        }

        return bytesRead;
    }

    @Override
    public void close() throws IOException {
        if (closed.compareAndSet(false, true)) {
            try {
                // Interrupt and wait for bridge thread
                bridgeThread.interrupt();
                try {
                    bridgeThread.join(1000); // Wait up to 1 second
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            } finally {
                // Close resources
                try {
                    selector.close();
                } catch (IOException e) {
                    // Ignore
                }
                try {
                    source.close();
                } catch (IOException e) {
                    // Ignore
                }
                try {
                    pipe.sink().close();
                } catch (IOException e) {
                    // Ignore
                }
            }
        }
    }
}
