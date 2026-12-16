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
package org.apache.beam.fn.harness.control;

import static com.google.common.base.Throwables.getStackTraceAsString;

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.util.EnumMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.beam.fn.harness.logging.BeamFnLoggingMDC;
import org.apache.beam.fn.harness.state.WorkCancelledException;
import org.apache.beam.model.fnexecution.v1.BeamFnApi;
import org.apache.beam.model.fnexecution.v1.BeamFnControlGrpc;
import org.apache.beam.model.pipeline.v1.Endpoints.ApiServiceDescriptor;
import org.apache.beam.sdk.fn.channel.ManagedChannelFactory;
import org.apache.beam.sdk.fn.stream.OutboundObserverFactory;
import org.apache.beam.sdk.function.ThrowingFunction;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Status;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A client for the Beam Fn Control API. Uses an unbounded internal queue to pull down an unbounded
 * number of requests.
 *
 * <p>Also can delegate to a set of handlers based upon the {@link
 * BeamFnApi.InstructionRequest.RequestCase request type}.
 *
 * <p>When the inbound instruction stream finishes successfully, the {@code onFinish} is completed
 * successfully signaling to the caller that this client will not produce any more {@link
 * BeamFnApi.InstructionRequest}s. If the inbound instruction stream errors, the {@code onFinish} is
 * completed exceptionally propagating the failure reason to the caller and signaling that this
 * client will not produce any more {@link BeamFnApi.InstructionRequest}s.
 */
public class BeamFnControlClient {
  private static final Logger LOG = LoggerFactory.getLogger(BeamFnControlClient.class);

  private final StreamObserver<BeamFnApi.InstructionResponse> outboundObserver;
  private final EnumMap<
          BeamFnApi.InstructionRequest.RequestCase,
          ThrowingFunction<BeamFnApi.InstructionRequest, BeamFnApi.InstructionResponse.Builder>>
      handlers;
  private final CompletableFuture<Object> onFinish;

  public BeamFnControlClient(
      ApiServiceDescriptor apiServiceDescriptor,
      ManagedChannelFactory channelFactory,
      OutboundObserverFactory outboundObserverFactory,
      Executor executor,
      EnumMap<
              BeamFnApi.InstructionRequest.RequestCase,
              ThrowingFunction<BeamFnApi.InstructionRequest, BeamFnApi.InstructionResponse.Builder>>
          handlers) {
    this(
        BeamFnControlGrpc.newStub(channelFactory.forDescriptor(apiServiceDescriptor)),
        outboundObserverFactory,
        executor,
        handlers);
  }

  public BeamFnControlClient(
      BeamFnControlGrpc.BeamFnControlStub controlStub,
      OutboundObserverFactory outboundObserverFactory,
      Executor executor,
      EnumMap<
              BeamFnApi.InstructionRequest.RequestCase,
              ThrowingFunction<BeamFnApi.InstructionRequest, BeamFnApi.InstructionResponse.Builder>>
          handlers) {
    this.onFinish = new CompletableFuture<>();
    this.handlers = handlers;
    this.outboundObserver =
        outboundObserverFactory.outboundObserverFor(
            controlStub::control, new InboundObserver(executor));
  }

  private static final Object COMPLETED = new Object();
  private static final int TARGET_BUNDLE_DRAINERS =
      Math.max(2, Runtime.getRuntime().availableProcessors());
  private static final long OVERFLOW_DELAY_MS = 1L;
  private static final ScheduledExecutorService OVERFLOW_SCHEDULER =
      Executors.newSingleThreadScheduledExecutor(
          new ThreadFactoryBuilder()
              .setDaemon(true)
              .setNameFormat("beam-fn-control-overflow-%d")
              .build());

  /**
   * A {@link StreamObserver} for the inbound stream that completes the future on stream
   * termination.
   *
   * <p>{@code PROCESS_BUNDLE} bursts are queued into a lock-free {@link ConcurrentLinkedQueue} and
   * drained by up to {@link #TARGET_BUNDLE_DRAINERS} active workers before returning to the
   * executor, avoiding per-bundle {@code SynchronousQueue} park/unpark futex storms on tiny
   * streaming bundles. If active drainers stall for {@link #OVERFLOW_DELAY_MS} (e.g. blocked on
   * I/O), additional drainers are spawned exponentially so unbounded concurrency and deadlock
   * freedom are preserved. Non-{@code PROCESS_BUNDLE} control requests (progress, split, register,
   * finalize) are always dispatched immediately to {@code executor}.
   */
  private class InboundObserver implements StreamObserver<BeamFnApi.InstructionRequest> {
    private final Executor executor;
    private final ConcurrentLinkedQueue<BeamFnApi.InstructionRequest> pendingBundles =
        new ConcurrentLinkedQueue<>();
    private final AtomicInteger pendingBundleCount = new AtomicInteger();
    private final AtomicInteger activeDrainers = new AtomicInteger();
    private final AtomicLong dequeuedBundles = new AtomicLong();
    private final AtomicBoolean overflowScheduled = new AtomicBoolean();
    private final Runnable drainTask = this::drainBundles;

    InboundObserver(Executor executorService) {
      this.executor = executorService;
    }

    private void processRequest(BeamFnApi.InstructionRequest request) {
      try {
        // Ensure that we set and clear the MDC since processing the request occurs in a worker
        // thread.
        BeamFnLoggingMDC.setInstructionId(request.getInstructionId());
        BeamFnApi.InstructionResponse response = delegateOnInstructionRequestType(request);
        sendInstructionResponse(response);
      } catch (Error e) {
        sendErrorResponse(e);
        throw e;
      } finally {
        BeamFnLoggingMDC.reset();
      }
    }

    private boolean tryAcquireDrainerSlot(boolean requireBacklog) {
      while (true) {
        int active = activeDrainers.get();
        if (active >= TARGET_BUNDLE_DRAINERS) {
          return false;
        }
        // Always spawn the first drainer immediately. For additional drainers, require queued
        // backlog (> active) so tiny 2-bundle bursts are drained by the already-running worker
        // instead of paying SynchronousQueue unpark/parkNanos for a second worker that wakes up to
        // an empty queue. Blocked drainers are still rescued by the 1 ms overflow timer.
        if (requireBacklog && active > 0 && pendingBundleCount.get() <= active) {
          return false;
        }
        if (activeDrainers.compareAndSet(active, active + 1)) {
          return true;
        }
      }
    }

    private void maybeSpawnDrainer() {
      if (tryAcquireDrainerSlot(true)) {
        try {
          executor.execute(drainTask);
        } catch (Throwable t) {
          activeDrainers.decrementAndGet();
          throw t;
        }
      } else {
        scheduleOverflowCheck();
      }
    }

    @SuppressWarnings("FutureReturnValueIgnored")
    private void scheduleOverflowCheck() {
      if (overflowScheduled.compareAndSet(false, true)) {
        final long snapshot = dequeuedBundles.get();
        OVERFLOW_SCHEDULER.schedule(
            () -> checkOverflow(snapshot), OVERFLOW_DELAY_MS, TimeUnit.MILLISECONDS);
      }
    }

    private void checkOverflow(long snapshot) {
      overflowScheduled.set(false);
      int queued = pendingBundleCount.get();
      if (queued <= 0 || pendingBundles.isEmpty()) {
        return;
      }
      int active = activeDrainers.get();
      long dequeued = dequeuedBundles.get();
      // Only grow past TARGET_BUNDLE_DRAINERS when existing drainers are stalled or falling behind.
      if (active == 0
          || dequeued == snapshot
          || (queued > active * 2 && (dequeued - snapshot) < active)) {
        int toSpawn = Math.min(queued, Math.max(1, active));
        for (int i = 0; i < toSpawn && !pendingBundles.isEmpty(); i++) {
          activeDrainers.incrementAndGet();
          try {
            executor.execute(drainTask);
          } catch (RejectedExecutionException e) {
            activeDrainers.decrementAndGet();
            return;
          } catch (Throwable t) {
            activeDrainers.decrementAndGet();
            throw t;
          }
        }
      }
      if (!pendingBundles.isEmpty()) {
        scheduleOverflowCheck();
      }
    }

    private void drainBundles() {
      boolean holdingSlot = true;
      try {
        while (true) {
          BeamFnApi.InstructionRequest req = pendingBundles.poll();
          if (req != null) {
            pendingBundleCount.decrementAndGet();
            dequeuedBundles.incrementAndGet();
            processRequest(req);
            continue;
          }
          activeDrainers.decrementAndGet();
          holdingSlot = false;
          if (pendingBundles.isEmpty()) {
            return;
          }
          if (tryAcquireDrainerSlot(false)) {
            holdingSlot = true;
            continue;
          }
          scheduleOverflowCheck();
          return;
        }
      } finally {
        if (holdingSlot) {
          activeDrainers.decrementAndGet();
          if (!pendingBundles.isEmpty()) {
            try {
              maybeSpawnDrainer();
            } catch (RejectedExecutionException ignored) {
              // Executor shutting down.
            }
          }
        }
      }
    }

    @Override
    public void onNext(BeamFnApi.InstructionRequest request) {
      if (LOG.isDebugEnabled()) {
        try {
          BeamFnLoggingMDC.setInstructionId(request.getInstructionId());
          LOG.debug("Received InstructionRequest {}", request);
        } finally {
          BeamFnLoggingMDC.reset();
        }
      }
      if (request.getRequestCase() == BeamFnApi.InstructionRequest.RequestCase.PROCESS_BUNDLE) {
        pendingBundles.offer(request);
        pendingBundleCount.incrementAndGet();
        maybeSpawnDrainer();
      } else {
        executor.execute(() -> processRequest(request));
      }
    }

    @Override
    public void onError(Throwable t) {
      onFinish.completeExceptionally(t);
    }

    @Override
    public void onCompleted() {
      onFinish.complete(COMPLETED);
    }
  }

  /** This method blocks until the control stream has completed. */
  public CompletableFuture<Object> terminationFuture() {
    return onFinish;
  }

  public BeamFnApi.InstructionResponse delegateOnInstructionRequestType(
      BeamFnApi.InstructionRequest value) {
    try {
      return handlers
          .getOrDefault(value.getRequestCase(), this::missingHandler)
          .apply(value)
          .setInstructionId(value.getInstructionId())
          .build();
    } catch (Exception e) {
      if (WorkCancelledException.isWorkCancelledException(e)) {
        LOG.info(
            "Instruction {} {} cancelled by runner",
            BeamFnApi.InstructionRequest.class.getSimpleName(),
            value.getInstructionId(),
            e);
      } else {
        LOG.error(
            "Exception while trying to handle {} {}",
            BeamFnApi.InstructionRequest.class.getSimpleName(),
            value.getInstructionId(),
            e);
      }
      return BeamFnApi.InstructionResponse.newBuilder()
          .setInstructionId(value.getInstructionId())
          .setError(getStackTraceAsString(e))
          .build();
    } catch (Error e) {
      LOG.error(
          "Error thrown when handling {} {}",
          BeamFnApi.InstructionRequest.class.getSimpleName(),
          value.getInstructionId(),
          e);
      throw e;
    }
  }

  public void sendInstructionResponse(BeamFnApi.InstructionResponse value) {
    LOG.debug("Sending InstructionResponse {}", value);
    outboundObserver.onNext(value);
  }

  private void sendErrorResponse(Error e) {
    onFinish.completeExceptionally(e);
    outboundObserver.onError(
        Status.INTERNAL
            .withDescription(String.format("%s: %s", e.getClass().getName(), e.getMessage()))
            .asException());
  }

  private BeamFnApi.InstructionResponse.Builder missingHandler(
      BeamFnApi.InstructionRequest request) {
    return BeamFnApi.InstructionResponse.newBuilder()
        .setError(String.format("Unknown InstructionRequest type %s", request.getRequestCase()));
  }
}
