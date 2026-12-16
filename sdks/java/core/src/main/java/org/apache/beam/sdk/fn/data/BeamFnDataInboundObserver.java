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
package org.apache.beam.sdk.fn.data;

import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.beam.model.fnexecution.v1.BeamFnApi;
import org.apache.beam.model.fnexecution.v1.BeamFnApi.Elements;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.fn.CancellableQueue;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Decodes {@link BeamFnApi.Elements} partitioning them using the provided {@link DataEndpoint}s and
 * {@link TimerEndpoint}s.
 *
 * <p>Note that this receiver uses a queue to buffer and pass elements from one thread to be
 * processed by the thread which invokes {@link #awaitCompletion}.
 *
 * <p>Closing the receiver will unblock any upstream producer and downstream consumer exceptionally.
 */
public class BeamFnDataInboundObserver implements CloseableFnDataReceiver<BeamFnApi.Elements> {

  /**
   * Creates a receiver that is able to consume elements multiplexing on to the provided set of
   * endpoints.
   */
  public static BeamFnDataInboundObserver forConsumers(
      List<DataEndpoint<?>> dataEndpoints, List<TimerEndpoint<?>> timerEndpoints) {
    return new BeamFnDataInboundObserver(dataEndpoints, timerEndpoints);
  }

  /** Holds the status of whether the endpoint has been completed or not. */
  private static class EndpointStatus<T> {
    final T endpoint;
    boolean isDone;

    EndpointStatus(T endpoint) {
      this.endpoint = endpoint;
    }
  }

  private final Map<String, EndpointStatus<DataEndpoint<?>>> transformIdToDataEndpoint;
  private final Map<String, Map<String, EndpointStatus<TimerEndpoint<?>>>>
      transformIdToTimerFamilyIdToTimerEndpoint;
  private final CancellableQueue<BeamFnApi.Elements> queue;

  // We use a custom exception for closing to avoid the expense of stack trace generation.
  @SuppressWarnings("StaticAssignmentOfThrowable")
  protected static class CloseException extends Exception {
    private CloseException() {
      super(
          "Inbound observer closed.",
          null,
          /* enableSuppression= */ false,
          /* writableStackTrace= */ false);
    }

    public static final CloseException INSTANCE = new CloseException();
  }

  private final int totalNumEndpoints;
  private int numEndpointsThatAreIncomplete;

  private final AtomicBoolean consumingReceivedData;

  private BeamFnDataInboundObserver(
      List<DataEndpoint<?>> dataEndpoints, List<TimerEndpoint<?>> timerEndpoints) {
    this.transformIdToDataEndpoint = new HashMap<>();
    for (DataEndpoint<?> endpoint : dataEndpoints) {
      transformIdToDataEndpoint.put(endpoint.getTransformId(), new EndpointStatus<>(endpoint));
    }
    this.transformIdToTimerFamilyIdToTimerEndpoint = new HashMap<>();
    for (TimerEndpoint<?> endpoint : timerEndpoints) {
      transformIdToTimerFamilyIdToTimerEndpoint
          .computeIfAbsent(endpoint.getTransformId(), unused -> new HashMap<>())
          .put(endpoint.getTimerFamilyId(), new EndpointStatus<>(endpoint));
    }
    this.queue = new CancellableQueue<>(100);
    this.totalNumEndpoints = dataEndpoints.size() + timerEndpoints.size();
    this.numEndpointsThatAreIncomplete = totalNumEndpoints;
    this.consumingReceivedData = new AtomicBoolean(false);
  }

  @Override
  public void accept(BeamFnApi.Elements elements) throws Exception {
    queue.put(elements);
  }

  @Override
  public void flush() throws Exception {
    throw new UnsupportedOperationException();
  }

  @Override
  public void close() throws Exception {
    queue.cancel(CloseException.INSTANCE);
  }

  public boolean isConsumingReceivedData() {
    return consumingReceivedData.get();
  }

  // Copies the elements of list to an array and removes references to elements that
  // have been iterated past.
  private static class DiscardingIterator<T> implements Iterator<T> {
    private int index = 0;
    private final @Nullable Object[] array;

    DiscardingIterator(List<T> list) {
      this.array = list.toArray();
    }

    @Override
    public boolean hasNext() {
      return index < array.length;
    }

    @Override
    public T next() {
      if (index >= array.length) {
        throw new NoSuchElementException();
      }
      @SuppressWarnings("unchecked")
      T result = (T) array[index];
      array[index] = null;
      ++index;
      return result;
    }
  }

  private static <T> Iterator<T> createDiscardingIterator(List<T> list) {
    if (list.isEmpty()) {
      return Collections.emptyIterator(); // Optimize empty lists, which are common for timers.
    }
    return new DiscardingIterator<>(list);
  }

  /**
   * Uses the callers thread to process all elements received until we receive the end of the stream
   * from the upstream producer for all endpoints specified.
   *
   * <p>Erroneous elements passed from the producer will be visible to the caller of this method.
   */
  public void awaitCompletion() throws Exception {
    try {
      while (true) {
        // The SDK indicates it has consumed all the received data before it attempts to take
        // more elements off the queue.
        consumingReceivedData.set(false);

        // We use discarding iterators and don't reference the elements longer than necessary to
        // avoid pinning possibly large data pages and making them ineligible for garbage
        // collection.
        Iterator<Elements.Data> dataIterator;
        Iterator<Elements.Timers> timersIterator;
        {
          BeamFnApi.Elements elements = queue.take();
          dataIterator = createDiscardingIterator(elements.getDataList());
          timersIterator = createDiscardingIterator(elements.getTimersList());
        }
        // The SDK is no longer blocked on receiving more data from the Runner.
        consumingReceivedData.set(true);
        if (multiplexElements(dataIterator, timersIterator)) {
          return;
        }
      }
    } catch (Exception e) {
      queue.cancel(e);
      throw e;
    } finally {
      consumingReceivedData.set(false);
      close();
    }
  }

  /**
   * Dispatches the data and timers from the elements to corresponding receivers. Returns true if
   * all the endpoints are done after elements dispatching.
   */
  public boolean multiplexElements(
      Iterator<Elements.Data> dataElements, Iterator<BeamFnApi.Elements.Timers> timerElements)
      throws Exception {
    while (dataElements.hasNext()) {
      // We're careful to avoid references to the full data while processing, allowing the input
      // stream to possibly cleanup memory as it advances.
      InputStream inputStream;
      EndpointStatus<DataEndpoint<?>> endpoint;
      boolean isLast;
      {
        Elements.Data data = dataElements.next();
        isLast = data.getIsLast();
        endpoint = transformIdToDataEndpoint.get(data.getTransformId());
        if (endpoint == null) {
          throw new IllegalStateException(
              String.format(
                  "Unable to find inbound data receiver for instruction %s and transform %s.",
                  data.getInstructionId(), data.getTransformId()));
        } else if (endpoint.isDone) {
          throw new IllegalStateException(
              String.format(
                  "Received data after inbound data receiver is done for instruction %s and transform %s.",
                  data.getInstructionId(), data.getTransformId()));
        }
        inputStream = unsynchronizedInputStream(data.getData());
      }
      Coder<Object> coder = (Coder<Object>) endpoint.endpoint.getCoder();
      FnDataReceiver<Object> receiver = (FnDataReceiver<Object>) endpoint.endpoint.getReceiver();
      while (inputStream.available() > 0) {
        receiver.accept(coder.decode(inputStream));
      }
      if (isLast) {
        endpoint.isDone = true;
        numEndpointsThatAreIncomplete -= 1;
      }
    }

    while (timerElements.hasNext()) {
      Elements.Timers timers = timerElements.next();
      Map<String, EndpointStatus<TimerEndpoint<?>>> timerFamilyIdToEndpoints =
          transformIdToTimerFamilyIdToTimerEndpoint.get(timers.getTransformId());
      if (timerFamilyIdToEndpoints == null) {
        throw new IllegalStateException(
            String.format(
                "Unable to find inbound timer receiver for instruction %s, transform %s, and timer family %s.",
                timers.getInstructionId(), timers.getTransformId(), timers.getTimerFamilyId()));
      }
      EndpointStatus<TimerEndpoint<?>> endpoint =
          timerFamilyIdToEndpoints.get(timers.getTimerFamilyId());
      if (endpoint == null) {
        throw new IllegalStateException(
            String.format(
                "Unable to find inbound timer receiver for instruction %s, transform %s, and timer family %s.",
                timers.getInstructionId(), timers.getTransformId(), timers.getTimerFamilyId()));
      } else if (endpoint.isDone) {
        throw new IllegalStateException(
            String.format(
                "Received timer after inbound timer receiver is done for instruction %s, transform %s, and timer family %s.",
                timers.getInstructionId(), timers.getTransformId(), timers.getTimerFamilyId()));
      }
      InputStream inputStream = unsynchronizedInputStream(timers.getTimers());
      Coder<Object> coder = (Coder<Object>) endpoint.endpoint.getCoder();
      FnDataReceiver<Object> receiver = (FnDataReceiver<Object>) endpoint.endpoint.getReceiver();
      while (inputStream.available() > 0) {
        receiver.accept(coder.decode(inputStream));
      }
      if (timers.getIsLast()) {
        endpoint.isDone = true;
        numEndpointsThatAreIncomplete -= 1;
      }
    }
    return numEndpointsThatAreIncomplete == 0;
  }

  /** Enables this receiver to be used again for another bundle. */
  public void reset() {
    numEndpointsThatAreIncomplete = totalNumEndpoints;
    for (EndpointStatus<?> value : transformIdToDataEndpoint.values()) {
      value.isDone = false;
    }
    for (Map<String, EndpointStatus<TimerEndpoint<?>>> value :
        transformIdToTimerFamilyIdToTimerEndpoint.values()) {
      for (EndpointStatus<?> status : value.values()) {
        status.isDone = false;
      }
    }
    queue.reset();
  }

  /**
   * Get all unfinished data and timers endpoints represented as [transform_id]:data and
   * [transform_id]:timers:[timer_family_id].
   */
  public List<String> getUnfinishedEndpoints() {
    List<String> unfinishedEndpoints = new ArrayList<>();
    for (Entry<String, EndpointStatus<DataEndpoint<?>>> endpointStatus :
        transformIdToDataEndpoint.entrySet()) {
      if (!endpointStatus.getValue().isDone) {
        unfinishedEndpoints.add(String.format("%s:data", endpointStatus.getKey()));
      }
    }
    for (Entry<String, Map<String, EndpointStatus<TimerEndpoint<?>>>> entry :
        transformIdToTimerFamilyIdToTimerEndpoint.entrySet()) {
      for (Entry<String, EndpointStatus<TimerEndpoint<?>>> timerFamilyStatus :
          entry.getValue().entrySet()) {
        if (!timerFamilyStatus.getValue().isDone) {
          unfinishedEndpoints.add(
              String.format("%s:timers:%s", entry.getKey(), timerFamilyStatus.getKey()));
        }
      }
    }
    return unfinishedEndpoints;
  }

  private static final InputStream EMPTY_INPUT_STREAM =
      new InputStream() {
        @Override
        public int read() {
          return -1;
        }

        @Override
        public int read(byte[] b, int off, int len) {
          if (b == null) {
            throw new NullPointerException();
          }
          if (off < 0 || len < 0 || len > b.length - off) {
            throw new IndexOutOfBoundsException();
          }
          return len == 0 ? 0 : -1;
        }

        @Override
        public long skip(long n) {
          return 0;
        }

        @Override
        public int available() {
          return 0;
        }
      };

  /**
   * Returns a zero-copy, unsynchronized {@link InputStream} backed by the read-only {@link
   * ByteBuffer} slices of {@code byteString}. Unlike {@link ByteString#newInput()}, this avoids
   * {@code ByteArrayInputStream}'s per-call monitor synchronization on every byte decoded.
   */
  private static InputStream unsynchronizedInputStream(ByteString byteString) {
    if (byteString.isEmpty()) {
      return EMPTY_INPUT_STREAM;
    }
    List<ByteBuffer> buffers = byteString.asReadOnlyByteBufferList();
    if (buffers.size() == 1) {
      return new SingleByteBufferInputStream(buffers.get(0));
    }
    return new MultiByteBufferInputStream(buffers);
  }

  private static final class SingleByteBufferInputStream extends InputStream {
    private final ByteBuffer buf;
    private int markPos;

    SingleByteBufferInputStream(ByteBuffer buf) {
      this.buf = buf;
      this.markPos = buf.position();
    }

    @Override
    public int read() {
      return buf.hasRemaining() ? (buf.get() & 0xFF) : -1;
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
      int rem = buf.remaining();
      if (rem == 0) {
        return -1;
      }
      int toRead = Math.min(len, rem);
      buf.get(b, off, toRead);
      return toRead;
    }

    @Override
    public long skip(long n) {
      if (n <= 0) {
        return 0;
      }
      int toSkip = (int) Math.min(n, buf.remaining());
      buf.position(buf.position() + toSkip);
      return toSkip;
    }

    @Override
    public int available() {
      return buf.remaining();
    }

    @Override
    public boolean markSupported() {
      return true;
    }

    @Override
    public void mark(int readlimit) {
      markPos = buf.position();
    }

    @Override
    public void reset() {
      buf.position(markPos);
    }
  }

  private static final class MultiByteBufferInputStream extends InputStream {
    private final @Nullable ByteBuffer[] chunks;
    private int chunkIdx;
    private @Nullable ByteBuffer current;
    private int remainingBytes;

    MultiByteBufferInputStream(List<ByteBuffer> buffers) {
      this.chunks = new ByteBuffer[buffers.size()];
      int total = 0;
      for (int i = 0; i < buffers.size(); i++) {
        ByteBuffer bb = buffers.get(i);
        this.chunks[i] = bb;
        total += bb.remaining();
      }
      this.remainingBytes = total;
      this.chunkIdx = 0;
      this.current = chunks.length > 0 ? chunks[0] : null;
      advanceIfEmpty();
    }

    private void advanceIfEmpty() {
      while (current != null && !current.hasRemaining()) {
        chunks[chunkIdx] = null;
        chunkIdx++;
        current = chunkIdx < chunks.length ? chunks[chunkIdx] : null;
      }
    }

    @Override
    public int read() {
      ByteBuffer buf = current;
      if (buf == null) {
        return -1;
      }
      int v = buf.get() & 0xFF;
      remainingBytes--;
      if (!buf.hasRemaining()) {
        advanceIfEmpty();
      }
      return v;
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
      if (current == null) {
        return -1;
      }
      int totalRead = 0;
      ByteBuffer buf;
      while (totalRead < len && (buf = current) != null) {
        int toRead = Math.min(len - totalRead, buf.remaining());
        buf.get(b, off + totalRead, toRead);
        totalRead += toRead;
        remainingBytes -= toRead;
        if (!buf.hasRemaining()) {
          advanceIfEmpty();
        }
      }
      return totalRead;
    }

    @Override
    public long skip(long n) {
      if (n <= 0 || current == null) {
        return 0;
      }
      long skipped = 0;
      ByteBuffer buf;
      while (skipped < n && (buf = current) != null) {
        int toSkip = (int) Math.min(n - skipped, buf.remaining());
        buf.position(buf.position() + toSkip);
        skipped += toSkip;
        remainingBytes -= toSkip;
        if (!buf.hasRemaining()) {
          advanceIfEmpty();
        }
      }
      return skipped;
    }

    @Override
    public int available() {
      return remainingBytes;
    }
  }
}
