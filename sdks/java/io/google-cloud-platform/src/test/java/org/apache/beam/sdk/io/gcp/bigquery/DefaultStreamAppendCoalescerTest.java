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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutures;
import com.google.api.core.SettableApiFuture;
import com.google.cloud.bigquery.storage.v1.AppendRowsResponse;
import com.google.cloud.bigquery.storage.v1.Exceptions;
import com.google.cloud.bigquery.storage.v1.ProtoRows;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryServicesImpl.DefaultStreamAppendCoalescer;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link DefaultStreamAppendCoalescer}. */
@RunWith(JUnit4.class)
public class DefaultStreamAppendCoalescerTest {

  private static ProtoRows makeRows(String prefix, int count) {
    ProtoRows.Builder b = ProtoRows.newBuilder();
    for (int i = 0; i < count; i++) {
      b.addSerializedRows(ByteString.copyFromUtf8(prefix + "-" + i));
    }
    return b.build();
  }

  @Test
  public void testIdleBypassThenCoalesceByTimer() throws Exception {
    List<ProtoRows> sent = new CopyOnWriteArrayList<>();
    AppendRowsResponse ok = AppendRowsResponse.getDefaultInstance();
    DefaultStreamAppendCoalescer coalescer =
        new DefaultStreamAppendCoalescer(
            rows -> {
              sent.add(rows);
              return ApiFutures.immediateFuture(ok);
            },
            500,
            512 * 1024,
            25L,
            TimeUnit.SECONDS.toNanos(5));

    // First call on an idle stream bypasses immediately with 0 ms linger.
    ApiFuture<AppendRowsResponse> f0 = coalescer.append(makeRows("idle", 2));
    assertSame(ok, f0.get(1, TimeUnit.SECONDS));
    assertEquals(1, sent.size());
    assertEquals(2, sent.get(0).getSerializedRowsCount());

    // Subsequent rapid calls coalesce into a single merged RPC fired by the linger timer.
    ApiFuture<AppendRowsResponse> f1 = coalescer.append(makeRows("a", 3));
    ApiFuture<AppendRowsResponse> f2 = coalescer.append(makeRows("b", 4));
    ApiFuture<AppendRowsResponse> f3 = coalescer.append(makeRows("c", 5));
    assertSame(ok, f1.get(2, TimeUnit.SECONDS));
    assertSame(ok, f2.get(2, TimeUnit.SECONDS));
    assertSame(ok, f3.get(2, TimeUnit.SECONDS));
    assertEquals(2, sent.size());
    assertEquals(12, sent.get(1).getSerializedRowsCount());
    assertEquals("a-0", sent.get(1).getSerializedRows(0).toStringUtf8());
    assertEquals("b-0", sent.get(1).getSerializedRows(3).toStringUtf8());
    assertEquals("c-4", sent.get(1).getSerializedRows(11).toStringUtf8());
    coalescer.flushAndClose();
  }

  @Test
  public void testFlushByMaxRowsAndLargeBypass() throws Exception {
    List<ProtoRows> sent = new CopyOnWriteArrayList<>();
    AppendRowsResponse ok = AppendRowsResponse.getDefaultInstance();
    DefaultStreamAppendCoalescer coalescer =
        new DefaultStreamAppendCoalescer(
            rows -> {
              sent.add(rows);
              return ApiFutures.immediateFuture(ok);
            },
            10,
            512 * 1024,
            5000L,
            TimeUnit.SECONDS.toNanos(5));

    // Prime active state.
    coalescer.append(makeRows("p", 1)).get(1, TimeUnit.SECONDS);
    // 6 + 4 hits maxRows=10 and flushes immediately (no 5s wait).
    ApiFuture<AppendRowsResponse> f1 = coalescer.append(makeRows("x", 6));
    ApiFuture<AppendRowsResponse> f2 = coalescer.append(makeRows("y", 4));
    assertSame(ok, f1.get(1, TimeUnit.SECONDS));
    assertSame(ok, f2.get(1, TimeUnit.SECONDS));
    assertEquals(2, sent.size());
    assertEquals(10, sent.get(1).getSerializedRowsCount());

    // Overflow: 7 pending + 6 new -> flushes 7 first, queues 6, flushAndClose drains 6.
    ApiFuture<AppendRowsResponse> f3 = coalescer.append(makeRows("m", 7));
    ApiFuture<AppendRowsResponse> f4 = coalescer.append(makeRows("n", 6));
    assertSame(ok, f3.get(1, TimeUnit.SECONDS));
    coalescer.flushAndClose();
    assertSame(ok, f4.get(1, TimeUnit.SECONDS));
    assertEquals(4, sent.size());
    assertEquals(7, sent.get(2).getSerializedRowsCount());
    assertEquals(6, sent.get(3).getSerializedRowsCount());

    // Large batch >= maxRows bypasses immediately even on active stream.
    ApiFuture<AppendRowsResponse> big = coalescer.append(makeRows("big", 12));
    assertSame(ok, big.get(1, TimeUnit.SECONDS));
    assertEquals(5, sent.size());
    assertEquals(12, sent.get(4).getSerializedRowsCount());
  }

  @Test
  public void testAppendSerializationErrorRemapping() throws Exception {
    List<SettableApiFuture<AppendRowsResponse>> inflight =
        Collections.synchronizedList(new ArrayList<>());
    DefaultStreamAppendCoalescer coalescer =
        new DefaultStreamAppendCoalescer(
            rows -> {
              SettableApiFuture<AppendRowsResponse> f = SettableApiFuture.create();
              inflight.add(f);
              return f;
            },
            10,
            512 * 1024,
            5000L,
            TimeUnit.SECONDS.toNanos(5));

    // Prime active state.
    ApiFuture<AppendRowsResponse> f0 = coalescer.append(makeRows("p", 1));
    inflight.get(0).set(AppendRowsResponse.getDefaultInstance());
    f0.get(1, TimeUnit.SECONDS);

    // Three entries of sizes 3, 4, 3 -> total 10 -> immediate flush.
    ApiFuture<AppendRowsResponse> fa = coalescer.append(makeRows("a", 3)); // [0..3)
    ApiFuture<AppendRowsResponse> fb = coalescer.append(makeRows("b", 4)); // [3..7)
    ApiFuture<AppendRowsResponse> fc = coalescer.append(makeRows("c", 3)); // [7..10)
    assertEquals(2, inflight.size());

    Map<Integer, String> errs = new HashMap<>();
    errs.put(1, "bad-a1");
    errs.put(7, "bad-c0");
    errs.put(9, "bad-c2");
    inflight
        .get(1)
        .setException(
            new Exceptions.AppendSerializationError(
                Status.INVALID_ARGUMENT.getCode().value(), "row error", "s/_default", errs));

    assertSerializationErrors(fa, Collections.singletonMap(1, "bad-a1"));
    assertSerializationErrors(fb, Collections.emptyMap());
    Map<Integer, String> expectedC = new HashMap<>();
    expectedC.put(0, "bad-c0");
    expectedC.put(2, "bad-c2");
    assertSerializationErrors(fc, expectedC);
    coalescer.flushAndClose();
  }

  @Test
  public void testGenericFailurePropagatedToAll() throws Exception {
    List<SettableApiFuture<AppendRowsResponse>> inflight =
        Collections.synchronizedList(new ArrayList<>());
    DefaultStreamAppendCoalescer coalescer =
        new DefaultStreamAppendCoalescer(
            rows -> {
              SettableApiFuture<AppendRowsResponse> f = SettableApiFuture.create();
              inflight.add(f);
              return f;
            },
            4,
            512 * 1024,
            5000L,
            TimeUnit.SECONDS.toNanos(5));

    ApiFuture<AppendRowsResponse> f0 = coalescer.append(makeRows("p", 1));
    inflight.get(0).set(AppendRowsResponse.getDefaultInstance());
    f0.get(1, TimeUnit.SECONDS);

    ApiFuture<AppendRowsResponse> f1 = coalescer.append(makeRows("a", 2));
    ApiFuture<AppendRowsResponse> f2 = coalescer.append(makeRows("b", 2));
    RuntimeException boom = Status.UNAVAILABLE.withDescription("boom").asRuntimeException();
    inflight.get(1).setException(boom);

    for (ApiFuture<AppendRowsResponse> f : java.util.Arrays.asList(f1, f2)) {
      try {
        f.get(1, TimeUnit.SECONDS);
        fail("expected failure");
      } catch (ExecutionException e) {
        assertSame(boom, e.getCause());
      }
    }
    coalescer.flushAndClose();
  }

  private static void assertSerializationErrors(
      ApiFuture<AppendRowsResponse> f, Map<Integer, String> expected) throws Exception {
    try {
      f.get(1, TimeUnit.SECONDS);
      fail("expected AppendSerializationError");
    } catch (ExecutionException e) {
      assertTrue(e.getCause() instanceof Exceptions.AppendSerializationError);
      Exceptions.AppendSerializationError ase = (Exceptions.AppendSerializationError) e.getCause();
      assertEquals(expected, ase.getRowIndexToErrorMessage());
      assertEquals("s/_default", ase.getStreamName());
    }
  }
}
