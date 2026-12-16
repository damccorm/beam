/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.sdk.io.gcp.bigquery;

import static com.google.common.base.Preconditions.checkState;

import com.google.api.services.bigquery.model.TableRow;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.util.UUID;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.fs.ResourceId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Writes {@link TableRow} objects out to a file. Used when doing batch load jobs into BigQuery. */
abstract class BigQueryRowWriter<T> implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(BigQueryRowWriter.class);
  private static final int OUTPUT_BUFFER_SIZE = 262144;

  /**
   * Unsynchronized buffered {@link OutputStream} that writes directly to a {@link
   * WritableByteChannel} and tracks total bytes written without per-write monitor locks or
   * intermediate {@code Channels.newOutputStream} wrapping.
   */
  private static final class ChannelBufferedCountingOutputStream extends OutputStream {
    private final WritableByteChannel channel;
    private final byte[] buf;
    private final ByteBuffer bb;
    private int pos = 0;
    private long totalBytes = 0;

    ChannelBufferedCountingOutputStream(WritableByteChannel channel, int bufferSize) {
      this.channel = channel;
      this.buf = new byte[bufferSize];
      this.bb = ByteBuffer.wrap(this.buf);
    }

    private void flushBuffer() throws IOException {
      if (pos > 0) {
        bb.clear();
        bb.limit(pos);
        while (bb.hasRemaining()) {
          channel.write(bb);
        }
        pos = 0;
      }
    }

    @Override
    public void write(int b) throws IOException {
      if (pos >= buf.length) {
        flushBuffer();
      }
      buf[pos++] = (byte) b;
      totalBytes++;
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      if (len <= 0) {
        return;
      }
      totalBytes += len;
      if (len <= buf.length - pos) {
        System.arraycopy(b, off, buf, pos, len);
        pos += len;
        return;
      }
      flushBuffer();
      if (len >= buf.length) {
        ByteBuffer src = ByteBuffer.wrap(b, off, len);
        while (src.hasRemaining()) {
          channel.write(src);
        }
      } else {
        System.arraycopy(b, off, buf, 0, len);
        pos = len;
      }
    }

    @Override
    public void flush() throws IOException {
      flushBuffer();
    }

    @Override
    public void close() throws IOException {
      flushBuffer();
    }

    long getCount() {
      return totalBytes;
    }
  }

  private ResourceId resourceId;
  private WritableByteChannel channel;
  private ChannelBufferedCountingOutputStream out;

  private boolean isClosed = false;

  static final class Result {
    final ResourceId resourceId;
    final long byteSize;

    public Result(ResourceId resourceId, long byteSize) {
      this.resourceId = resourceId;
      this.byteSize = byteSize;
    }
  }

  BigQueryRowWriter(String basename, String mimeType) throws Exception {
    String uId = UUID.randomUUID().toString();
    resourceId = FileSystems.matchNewResource(basename + uId, false);
    LOG.info("Opening {} to {}.", this.getClass().getSimpleName(), resourceId);
    channel = FileSystems.create(resourceId, mimeType);
    out = new ChannelBufferedCountingOutputStream(channel, OUTPUT_BUFFER_SIZE);
  }

  protected OutputStream getOutputStream() {
    return out;
  }

  abstract void write(T value) throws IOException, BigQueryRowSerializationException;

  long getByteSize() {
    return out.getCount();
  }

  @Override
  public void close() throws IOException {
    checkState(!isClosed, "Already closed");
    isClosed = true;
    try {
      out.close();
    } finally {
      channel.close();
    }
  }

  Result getResult() {
    checkState(isClosed, "Not yet closed");
    return new Result(resourceId, out.getCount());
  }

  public static class BigQueryRowSerializationException extends Exception {

    public BigQueryRowSerializationException(Exception e) {
      super(e);
    }
  }
}
