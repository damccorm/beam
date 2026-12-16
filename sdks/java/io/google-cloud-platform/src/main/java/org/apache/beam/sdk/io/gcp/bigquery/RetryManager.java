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

import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutureCallback;
import com.google.api.core.ApiFutures;
import com.google.common.collect.Queues;
import com.google.common.util.concurrent.MoreExecutors;
import java.time.Instant;
import java.util.Queue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.beam.sdk.io.gcp.bigquery.RetryManager.Operation.Context;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.util.BackOff;
import org.apache.beam.sdk.util.BackOffUtils;
import org.apache.beam.sdk.util.FluentBackoff;
import org.apache.beam.sdk.util.Preconditions;
import org.apache.beam.sdk.util.Sleeper;
import org.joda.time.Duration;

/**
 * Retry manager used by Storage API operations. This class manages a sequence of operations (e.g.
 * sequential appends to a stream) and retries of those operations. If any one operation fails, then
 * all subsequent operations are expected to fail true and will all be retried.
 */
class RetryManager<ResultT, ContextT extends Context<ResultT>> {
  private Queue<Operation<ResultT, ContextT>> operations;
  private final BackOff backoff;
  // Callback.onSuccess/onFailure only records completion timestamp, evaluates the lightweight
  // hasSucceeded predicate, and releases a CountDownLatch; running directly on the completing
  // thread avoids cached-thread-pool SynchronousQueue handoff and park/unpark overhead per RPC.
  private static final Executor executor = MoreExecutors.directExecutor();

  // Enum returned by onError indicating whether errors should be retried.
  enum RetryType {
    // The in-flight operations will not be retried.
    DONT_RETRY,
    // All operations will be retried.
    RETRY_ALL_OPERATIONS
  };

  static class WrappedFailure extends Throwable {
    @Nullable private final Object result;

    public WrappedFailure(@Nullable Object result) {
      this.result = result;
    }

    @Nullable
    Object getResult() {
      return result;
    }
  }

  RetryManager(Duration initialBackoff, Duration maxBackoff, int maxRetries) {
    this.operations = Queues.newArrayDeque();
    backoff =
        FluentBackoff.DEFAULT
            .withInitialBackoff(initialBackoff)
            .withMaxBackoff(maxBackoff)
            .withMaxRetries(maxRetries)
            .backoff();
  }

  RetryManager(
      Duration initialBackoff, Duration maxBackoff, int maxRetries, Counter throttledTimeCounter) {
    this.operations = Queues.newArrayDeque();
    backoff =
        FluentBackoff.DEFAULT
            .withInitialBackoff(initialBackoff)
            .withMaxBackoff(maxBackoff)
            .withMaxRetries(maxRetries)
            .withThrottledTimeCounter(throttledTimeCounter)
            .backoff();
  }

  static class Operation<ResultT, ContextT extends Context<ResultT>> {
    static class Context<ResultT> {
      private @Nullable Throwable error = null;
      private @Nullable ResultT result = null;
      private @Nullable Instant operationStartTime = null;
      private @Nullable Instant operationEndTime = null;
      private long operationStartTimeMillis = Long.MIN_VALUE;
      private long operationEndTimeMillis = Long.MIN_VALUE;

      public void setError(@Nullable Throwable error) {
        this.error = error;
      }

      public @Nullable Throwable getError() {
        return error;
      }

      public void setResult(@Nullable ResultT result) {
        this.result = result;
      }

      public @Nullable ResultT getResult() {
        return result;
      }

      public void setOperationStartTime(@Nullable Instant operationStartTime) {
        this.operationStartTime = operationStartTime;
        this.operationStartTimeMillis = Long.MIN_VALUE;
      }

      public @Nullable Instant getOperationStartTime() {
        if (operationStartTime == null && operationStartTimeMillis != Long.MIN_VALUE) {
          operationStartTime = Instant.ofEpochMilli(operationStartTimeMillis);
        }
        return operationStartTime;
      }

      public void setOperationEndTime(@Nullable Instant operationEndTime) {
        this.operationEndTime = operationEndTime;
        this.operationEndTimeMillis = Long.MIN_VALUE;
      }

      public @Nullable Instant getOperationEndTime() {
        if (operationEndTime == null && operationEndTimeMillis != Long.MIN_VALUE) {
          operationEndTime = Instant.ofEpochMilli(operationEndTimeMillis);
        }
        return operationEndTime;
      }

      void setOperationStartTimeMillis(long millis) {
        this.operationStartTime = null;
        this.operationStartTimeMillis = millis;
      }

      void setOperationEndTimeMillis(long millis) {
        this.operationEndTime = null;
        this.operationEndTimeMillis = millis;
      }

      long getOperationElapsedMillis() {
        if (operationStartTime != null && operationEndTime != null) {
          return java.time.Duration.between(operationStartTime, operationEndTime).toMillis();
        }
        if (operationStartTimeMillis != Long.MIN_VALUE
            && operationEndTimeMillis != Long.MIN_VALUE) {
          return operationEndTimeMillis - operationStartTimeMillis;
        }
        @Nullable Instant start = getOperationStartTime();
        @Nullable Instant end = getOperationEndTime();
        if (start == null || end == null) {
          return -1L;
        }
        return java.time.Duration.between(start, end).toMillis();
      }
    }

    private final Function<ContextT, ApiFuture<ResultT>> runOperation;
    private final Function<Iterable<ContextT>, RetryType> onError;
    private final Consumer<ContextT> onSuccess;
    private final Function<ResultT, Boolean> hasSucceeded;
    @Nullable private ApiFuture<ResultT> future = null;
    @Nullable private Callback<ResultT> callback = null;
    ContextT context;

    public Operation(
        Function<ContextT, ApiFuture<ResultT>> runOperation,
        Function<Iterable<ContextT>, RetryType> onError,
        Consumer<ContextT> onSuccess,
        Function<ResultT, Boolean> hasSucceeded,
        ContextT context) {
      this.runOperation = runOperation;
      this.onError = onError;
      this.onSuccess = onSuccess;
      this.hasSucceeded = hasSucceeded;
      this.context = context;
    }

    void run(Executor executor) {
      this.context.setOperationStartTimeMillis(System.currentTimeMillis());
      this.context.setOperationEndTimeMillis(Long.MIN_VALUE);
      this.future = runOperation.apply(context);
      this.callback = new Callback<>(hasSucceeded);
      ApiFutures.addCallback(future, callback, executor);
    }

    boolean await() throws Exception {
      Callback<ResultT> callback = Preconditions.checkStateNotNull(this.callback);
      callback.await();
      return callback.getFailed();
    }
  }

  private static class Callback<ResultT> implements ApiFutureCallback<ResultT> {
    private final CountDownLatch waiter;
    private final Function<ResultT, Boolean> hasSucceeded;
    @Nullable private volatile Throwable failure = null;
    private volatile boolean failed = false;
    private volatile long operationEndTimeMillis = Long.MIN_VALUE;

    Callback(Function<ResultT, Boolean> hasSucceeded) {
      this.waiter = new CountDownLatch(1);
      this.hasSucceeded = hasSucceeded;
    }

    boolean isDone() {
      return waiter.getCount() == 0;
    }

    void await() throws InterruptedException {
      waiter.await();
    }

    boolean await(long timeoutSec) throws InterruptedException {
      return waiter.await(timeoutSec, TimeUnit.SECONDS);
    }

    @Override
    public void onFailure(Throwable t) {
      operationEndTimeMillis = System.currentTimeMillis();
      failure = t;
      failed = true;
      waiter.countDown();
    }

    @Override
    public void onSuccess(ResultT result) {
      operationEndTimeMillis = System.currentTimeMillis();
      if (hasSucceeded.apply(result)) {
        failure = null;
      } else {
        failure = new WrappedFailure(result);
        failed = true;
      }
      waiter.countDown();
    }

    @Nullable
    Throwable getFailure() {
      return failure;
    }

    boolean getFailed() {
      return failed;
    }

    long getOperationEndTimeMillis() {
      return operationEndTimeMillis;
    }
  }

  void addOperation(
      Function<ContextT, ApiFuture<ResultT>> runOperation,
      Function<Iterable<ContextT>, RetryType> onError,
      Consumer<ContextT> onSuccess,
      ContextT context)
      throws Exception {
    addOperation(runOperation, onError, onSuccess, r -> true, context);
  }

  void addOperation(
      Function<ContextT, ApiFuture<ResultT>> runOperation,
      Function<Iterable<ContextT>, RetryType> onError,
      Consumer<ContextT> onSuccess,
      Function<ResultT, Boolean> hasSucceeded,
      ContextT context)
      throws Exception {
    addOperation(new Operation<>(runOperation, onError, onSuccess, hasSucceeded, context));
  }

  void addAndRunOperation(
      Function<ContextT, ApiFuture<ResultT>> runOperation,
      Function<Iterable<ContextT>, RetryType> onError,
      Consumer<ContextT> onSuccess,
      ContextT context)
      throws Exception {
    addAndRunOperation(new Operation<>(runOperation, onError, onSuccess, r -> true, context));
  }

  void addAndRunOperation(
      Function<ContextT, ApiFuture<ResultT>> runOperation,
      Function<Iterable<ContextT>, RetryType> onError,
      Consumer<ContextT> onSuccess,
      Function<ResultT, Boolean> hasSucceeded,
      ContextT context)
      throws Exception {
    addAndRunOperation(new Operation<>(runOperation, onError, onSuccess, hasSucceeded, context));
  }

  void addOperation(Operation<ResultT, ContextT> operation) {
    operations.add(operation);
  }

  void addAndRunOperation(Operation<ResultT, ContextT> operation) {
    operation.run(executor);
    operations.add(operation);
  }

  void run(boolean await) throws Exception {
    for (Operation<ResultT, ContextT> operation : operations) {
      operation.run(executor);
    }
    if (await) {
      await();
    }
  }

  int getRemainingOperationCount() {
    return operations.size();
  }

  Iterable<ContextT> getRemainingContexts() {
    return operations.stream().map(o -> o.context).collect(Collectors.toList());
  }

  boolean isHeadDone() {
    Operation<ResultT, ContextT> head = this.operations.peek();
    return head != null && head.callback != null && head.callback.isDone();
  }

  void drainCompleted() throws Exception {
    while (isHeadDone()) {
      awaitHead();
    }
  }

  void awaitHead() throws Exception {
    while (!this.operations.isEmpty()) {
      Operation<ResultT, ContextT> operation = this.operations.element();
      boolean failed = operation.await();
      @Nullable Callback<?> callback = operation.callback;
      if (callback != null) {
        operation.context.setOperationEndTimeMillis(callback.getOperationEndTimeMillis());
      }
      if (failed) {
        Throwable failure = Preconditions.checkStateNotNull(operation.callback).getFailure();
        operation.context.setError(failure);
        RetryType retryType =
            operation.onError.apply(
                operations.stream().map(o -> o.context).collect(Collectors.toList()));
        if (retryType == RetryType.DONT_RETRY) {
          operations.clear();
          return;
        } else {
          checkState(RetryType.RETRY_ALL_OPERATIONS == retryType);
          if (!BackOffUtils.next(Sleeper.DEFAULT, backoff)) {
            throw new RuntimeException(failure);
          }
          for (Operation<ResultT, ?> awaitOperation : operations) {
            awaitOperation.await();
          }
          // Run all the operations again.
          run(false);
        }
      } else {
        operation.context.setResult(Preconditions.checkStateNotNull(operation.future).get());
        operation.onSuccess.accept(operation.context);
        operations.remove();
        backoff.reset();
        return;
      }
    }
  }

  void await() throws Exception {
    while (!this.operations.isEmpty()) {
      awaitHead();
    }
  }
}
