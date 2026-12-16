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
package org.apache.beam.sdk.fn.stream;

import static com.google.common.base.Preconditions.checkState;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.fn.data.WeightedList;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;

/**
 * {@link DataStreamDecoder} treats multiple {@link ByteString}s as a single input stream decoding
 * values with the supplied iterator. {@link #outbound(OutputChunkConsumer)} treats a single {@link
 * OutputStream} as multiple {@link ByteString}s.
 */
@SuppressWarnings({
  "rawtypes", // TODO(https://github.com/apache/beam/issues/20447)
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class DataStreams {
  public static final int DEFAULT_OUTBOUND_BUFFER_LIMIT_BYTES = 1_000_000;

  /** The number of bytes to add to cache estimates for each element in the weighted list. */
  private static final long BYTES_LIST_ELEMENT_OVERHEAD = 8L;

  /**
   * Converts a single element delimited {@link OutputStream} into multiple {@link ByteString
   * ByteStrings}.
   *
   * <p>Note that users must call {@link ElementDelimitedOutputStream#delimitElement} after each
   * element.
   *
   * <p>Note that this {@link OutputStream} follows the Beam Fn API specification for forcing values
   * that encode producing zero bytes to produce exactly one byte.
   */
  public static ElementDelimitedOutputStream outbound(OutputChunkConsumer<ByteString> consumer) {
    return outbound(consumer, DEFAULT_OUTBOUND_BUFFER_LIMIT_BYTES);
  }

  /**
   * Converts a single element delimited {@link OutputStream} into multiple {@link ByteString
   * ByteStrings} using the specified maximum chunk size.
   *
   * <p>Note that users must call {@link ElementDelimitedOutputStream#delimitElement} after each
   * element.
   *
   * <p>Note that this {@link OutputStream} follows the Beam Fn API specification for forcing values
   * that encode producing zero bytes to produce exactly one byte.
   */
  public static ElementDelimitedOutputStream outbound(
      OutputChunkConsumer<ByteString> consumer, int maximumChunkSize) {
    return new ElementDelimitedOutputStream(consumer, maximumChunkSize);
  }

  /**
   * An adapter which wraps an {@link OutputChunkConsumer} as an {@link OutputStream}.
   *
   * <p>Note that this adapter follows the Beam Fn API specification for forcing values that encode
   * producing zero bytes to produce exactly one byte.
   *
   * <p>Note that users must invoke {@link #delimitElement} at each element boundary.
   */
  public static final class ElementDelimitedOutputStream extends OutputStream {
    private final OutputChunkConsumer<ByteString> consumer;
    private final ByteStringOutputStream output;
    private final int maximumChunkSize;
    int previousPosition;

    public ElementDelimitedOutputStream(
        OutputChunkConsumer<ByteString> consumer, int maximumChunkSize) {
      this.consumer = consumer;
      this.maximumChunkSize = maximumChunkSize;
      this.output = new ByteStringOutputStream(maximumChunkSize);
    }

    public void delimitElement() throws IOException {
      // If the previous encoding was exactly zero bytes, output a single marker byte as per
      // https://s.apache.org/beam-fn-api-send-and-receive-data
      if (previousPosition == output.size()) {
        write(0);
      }
      previousPosition = output.size();
    }

    @Override
    public void write(int i) throws IOException {
      output.write(i);
      if (maximumChunkSize == output.size()) {
        internalFlush();
      }
    }

    @Override
    public void write(byte[] b, int offset, int length) throws IOException {
      int spaceRemaining = maximumChunkSize - output.size();
      // Fill the first partially filled buffer.
      if (length > spaceRemaining) {
        output.write(b, offset, spaceRemaining);
        offset += spaceRemaining;
        length -= spaceRemaining;
        internalFlush();
      }
      // Fill buffers completely.
      while (length > maximumChunkSize) {
        output.write(b, offset, maximumChunkSize);
        offset += maximumChunkSize;
        length -= maximumChunkSize;
        internalFlush();
      }
      // Fill any remainder.
      output.write(b, offset, length);
    }

    @Override
    public void close() throws IOException {
      if (output.size() > 0) {
        consumer.read(output.toByteString());
      }
      output.close();
    }

    /** Can only be called if at least one byte has been written. */
    private void internalFlush() throws IOException {
      consumer.read(output.toByteStringAndReset());
      // Set the previous position to an invalid position representing that a previous buffer
      // was written to.
      previousPosition = -1;
    }
  }

  /**
   * A callback which is invoked whenever the {@link #outbound} {@link OutputStream} becomes full.
   *
   * <p>{@link #outbound(OutputChunkConsumer)}.
   */
  public interface OutputChunkConsumer<T> {
    void read(T chunk) throws IOException;
  }

  /**
   * An adapter which converts an {@link InputStream} to a {@link PrefetchableIterator} of {@code T}
   * values using the specified {@link Coder}.
   *
   * <p>Note that this adapter follows the Beam Fn API specification for forcing values that decode
   * consuming zero bytes to consuming exactly one byte.
   *
   * <p>Note that access to the underlying {@link InputStream} is lazy and will only be invoked on
   * first access to {@link #next}, {@link #hasNext}, {@link #isReady}, and {@link #prefetch}.
   *
   * <p>Note that {@link #isReady} and {@link #prefetch} rely on non-empty {@link ByteString}s being
   * returned via the underlying {@link PrefetchableIterator} otherwise the {@link #prefetch} will
   * seemingly make zero progress yet will actually advance through the empty pages.
   */
  public static class DataStreamDecoder<T> implements PrefetchableIterator<T> {
    private final PrefetchableIterator<ByteString> inputByteStrings;
    private final Inbound inbound;
    private final Coder<T> coder;

    public DataStreamDecoder(Coder<T> coder, PrefetchableIterator<ByteString> inputStream) {
      this.coder = coder;
      this.inputByteStrings = inputStream;
      this.inbound = new Inbound();
    }

    /**
     * Skips any remaining bytes in the current {@link ByteString} moving to the next {@link
     * ByteString} in the underlying {@link ByteString} {@link Iterator iterator} and decoding
     * elements till at the next boundary.
     */
    public WeightedList<T> decodeFromChunkBoundaryToChunkBoundary() {
      ByteString byteString = inputByteStrings.next();
      inbound.loadByteString(byteString);

      int previousChunkId = inbound.chunkId;
      List<T> rvals = new ArrayList<>();
      while (previousChunkId == inbound.chunkId && inbound.remaining != 0) {
        T next = next();
        rvals.add(next);
      }
      // We don't support seeking backwards so release the memory of the last
      // page if it is completed.
      if (inbound.remaining == 0) {
        inbound.clearCurrent();
      }

      // Uses the size of the ByteString as an approximation for the heap size occupied by the
      // page, considering an overhead of {@link BYTES_LIST_ELEMENT_OVERHEAD} for each element.
      long elementOverhead = rvals.size() * BYTES_LIST_ELEMENT_OVERHEAD;
      long totalWeight = byteString.size() + elementOverhead;

      return WeightedList.of(rvals, totalWeight);
    }

    @Override
    public boolean isReady() {
      return inbound.isReady();
    }

    @Override
    public void prefetch() {
      if (!isReady()) {
        inputByteStrings.prefetch();
      }
    }

    @Override
    public boolean hasNext() {
      return !inbound.isEof();
    }

    @Override
    public T next() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }

      try {
        long previousPosition = inbound.position;
        int previousChunkId = inbound.chunkId;
        T next = coder.decode(inbound);
        // Skip one byte if decoding the value consumed 0 bytes.
        if (previousPosition == inbound.position && previousChunkId == inbound.chunkId) {
          checkState(inbound.read() != -1, "Unexpected EOF reached");
        }
        return next;
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    }

    @Override
    public void remove() {
      throw new UnsupportedOperationException();
    }

    private static final ByteBuffer EMPTY_BUFFER = ByteBuffer.allocate(0);

    /**
     * An unsynchronized input stream which concatenates multiple {@link ByteString}s directly over
     * their read-only {@link ByteBuffer} views, avoiding {@code ByteArrayInputStream} monitor
     * overhead on per-byte reads. Lazily accesses the {@link Iterator} on first access.
     *
     * <p>Closing this input stream has no effect.
     */
    private class Inbound extends InputStream {
      private int chunkId;
      private int position; // Position within the current ByteString.
      private int remaining; // Bytes remaining in the current ByteString.
      private ByteBuffer currentBuffer;
      private List<ByteBuffer> remainingBuffers;
      private int nextBufferIndex;

      public Inbound() {
        this.currentBuffer = EMPTY_BUFFER;
      }

      void loadByteString(ByteString byteString) {
        chunkId++;
        position = 0;
        int size = byteString.size();
        remaining = size;
        if (size == 0) {
          currentBuffer = EMPTY_BUFFER;
          remainingBuffers = null;
          nextBufferIndex = 0;
          return;
        }
        List<ByteBuffer> bufs = byteString.asReadOnlyByteBufferList();
        if (bufs.size() == 1) {
          currentBuffer = bufs.get(0);
          remainingBuffers = null;
          nextBufferIndex = 0;
        } else {
          remainingBuffers = bufs;
          nextBufferIndex = 0;
          advanceNonEmptyBuffer();
        }
      }

      void clearCurrent() {
        position = 0;
        remaining = 0;
        currentBuffer = EMPTY_BUFFER;
        remainingBuffers = null;
        nextBufferIndex = 0;
      }

      private void advanceNonEmptyBuffer() {
        List<ByteBuffer> bufs = this.remainingBuffers;
        if (bufs != null) {
          int size = bufs.size();
          while (nextBufferIndex < size) {
            ByteBuffer candidate = bufs.get(nextBufferIndex++);
            if (candidate.hasRemaining()) {
              currentBuffer = candidate;
              return;
            }
          }
        }
        currentBuffer = EMPTY_BUFFER;
      }

      @Override
      public int available() {
        return remaining;
      }

      public boolean isReady() {
        while (remaining == 0) {
          if (!inputByteStrings.isReady()) {
            return false;
          }
          if (!inputByteStrings.hasNext()) {
            return true;
          }
          loadByteString(inputByteStrings.next());
        }
        return true;
      }

      public boolean isEof() {
        while (remaining == 0) {
          if (!inputByteStrings.hasNext()) {
            return true;
          }
          loadByteString(inputByteStrings.next());
        }
        return false;
      }

      @Override
      public int read() {
        while (remaining == 0) {
          if (!inputByteStrings.hasNext()) {
            return -1;
          }
          loadByteString(inputByteStrings.next());
        }
        if (!currentBuffer.hasRemaining()) {
          advanceNonEmptyBuffer();
        }
        remaining--;
        position++;
        return currentBuffer.get() & 0xFF;
      }

      @Override
      public int read(byte[] b, int off, int len) {
        if (b == null) {
          throw new NullPointerException();
        }
        if (off < 0 || len < 0 || len > b.length - off) {
          throw new IndexOutOfBoundsException();
        }
        if (len == 0) {
          return 0;
        }
        int remainingLen = len;
        int bytesRead = 0;
        while (remainingLen > 0) {
          while (remaining == 0) {
            if (!inputByteStrings.hasNext()) {
              return bytesRead > 0 ? bytesRead : -1;
            }
            loadByteString(inputByteStrings.next());
          }
          if (!currentBuffer.hasRemaining()) {
            advanceNonEmptyBuffer();
          }
          int toCopy = Math.min(remainingLen, currentBuffer.remaining());
          currentBuffer.get(b, off + bytesRead, toCopy);
          remaining -= toCopy;
          position += toCopy;
          bytesRead += toCopy;
          remainingLen -= toCopy;
        }
        return bytesRead;
      }
    }
  }
}
