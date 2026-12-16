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
package org.apache.beam.sdk.testing.benchmarks.dataflow.streaming;

import java.util.Map;
import org.apache.beam.sdk.coders.DoubleCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.state.MapState;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.state.Timer;
import org.apache.beam.sdk.state.TimerSpec;
import org.apache.beam.sdk.state.TimerSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.testing.benchmarks.dataflow.BenchmarkRecord;
import org.apache.beam.sdk.testing.benchmarks.dataflow.batch.CoreEngineBatchTopologies;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Sessions;
import org.apache.beam.sdk.transforms.windowing.SlidingWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.joda.time.Duration;

/** Core baseline streaming topologies: S1 through S7. */
@SuppressWarnings({"nullness"})
public final class CoreStreamingTopologies {

  private CoreStreamingTopologies() {}

  /** S1: Stateless pass-through ingestion (no user state). */
  public static PCollection<Row> applyS1StatelessPassthrough(PCollection<Row> input) {
    return input
        .apply(
            "S1/StatelessPassThrough",
            ParDo.of(
                new DoFn<Row, Row>() {
                  @ProcessElement
                  public void processElement(@Element Row r, OutputReceiver<Row> out) {
                    out.output(
                        BenchmarkRecord.createRow(
                            r.getString("record_key"),
                            r.getInt64("event_ts_ms"),
                            r.getInt64("customer_id"),
                            r.getInt64("item_id"),
                            r.getDouble("metric_value"),
                            r.getInt32("category"),
                            r.getString("payload")));
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /** S2: Single-hop raw GroupByKey in 1m FixedWindows. */
  public static PCollection<Row> applyS2SingleHopGroupByKey(
      PCollection<Row> input, long windowSec) {
    return input
        .apply(
            "S2/FixedWindow",
            Window.into(FixedWindows.of(Duration.standardSeconds(Math.max(1L, windowSec)))))
        .apply(
            "S2/KeyByRecordKey",
            MapElements.into(
                    TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                .via(r -> KV.of(r.getString("record_key"), r)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .apply("S2/GroupByKey", GroupByKey.create())
        .apply(
            "S2/EmitGrouped",
            ParDo.of(
                new DoFn<KV<String, Iterable<Row>>, Row>() {
                  @ProcessElement
                  public void processElement(
                      @Element KV<String, Iterable<Row>> kv, OutputReceiver<Row> out) {
                    for (Row r : kv.getValue()) {
                      out.output(r);
                    }
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /** S3: 2m FixedWindow stateful ValueState read-modify-write with window-end event timer. */
  public static PCollection<Row> applyS3FixedWindowValueStateRmw(
      PCollection<Row> input, long windowSec) {
    return input
        .apply(
            "S3/FixedWindow",
            Window.into(FixedWindows.of(Duration.standardSeconds(Math.max(1L, windowSec)))))
        .apply(
            "S3/KeyByRecordKey",
            MapElements.into(
                    TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                .via(r -> KV.of(r.getString("record_key"), r)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .apply("S3/ValueStateRmwDoFn", ParDo.of(new ValueStateRmwDoFn()))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /** S4: 2m FixedWindow stateful MapState subkey access (100 subkeys per key). */
  public static PCollection<Row> applyS4FixedWindowMapState(
      PCollection<Row> input, long windowSec, int subkeysPerKey) {
    return input
        .apply(
            "S4/FixedWindow",
            Window.into(FixedWindows.of(Duration.standardSeconds(Math.max(1L, windowSec)))))
        .apply(
            "S4/KeyByRecordKey",
            MapElements.into(
                    TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                .via(r -> KV.of(r.getString("record_key"), r)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .apply(
            "S4/MapStateSubkeyDoFn", ParDo.of(new MapStateSubkeyDoFn(Math.max(1, subkeysPerKey))))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /** S5: 30s-gap merging SessionWindows Combine.perKey. */
  public static PCollection<Row> applyS5SessionWindowsCombine(
      PCollection<Row> input, long sessionGapSec) {
    return input
        .apply(
            "S5/SessionWindows",
            Window.into(
                Sessions.withGapDuration(Duration.standardSeconds(Math.max(1L, sessionGapSec)))))
        .apply(
            "S5/KeyByRecordKey",
            MapElements.into(
                    TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                .via(r -> KV.of(r.getString("record_key"), r)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .apply(
            "S5/CombinePerKey",
            Combine.perKey(new CoreEngineBatchTopologies.MetricStatsCombineFn()))
        .apply(
            "S5/StatsToRow",
            ParDo.of(
                new DoFn<KV<String, CoreEngineBatchTopologies.MetricStats>, Row>() {
                  @ProcessElement
                  public void processElement(
                      @Element KV<String, CoreEngineBatchTopologies.MetricStats> kv,
                      OutputReceiver<Row> out) {
                    CoreEngineBatchTopologies.MetricStats s = kv.getValue();
                    out.output(
                        BenchmarkRecord.createRow(
                            kv.getKey(),
                            s.maxTsMs,
                            s.count,
                            s.sampleItemId,
                            s.sum,
                            0,
                            "s5_session"));
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /** S6: 120s/10s SlidingWindows (12x pane overlap) BagState accumulation via GroupByKey. */
  public static PCollection<Row> applyS6SlidingWindowsBagState(
      PCollection<Row> input, long windowSec, long slideSec) {
    return input
        .apply(
            "S6/SlidingWindows",
            Window.into(
                SlidingWindows.of(Duration.standardSeconds(Math.max(2L, windowSec)))
                    .every(Duration.standardSeconds(Math.max(1L, slideSec)))))
        .apply(
            "S6/KeyByRecordKey",
            MapElements.into(
                    TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                .via(r -> KV.of(r.getString("record_key"), r)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .apply("S6/BagStateGroupByKey", GroupByKey.create())
        .apply(
            "S6/EmitBagSummary",
            ParDo.of(
                new DoFn<KV<String, Iterable<Row>>, Row>() {
                  @ProcessElement
                  public void processElement(
                      @Element KV<String, Iterable<Row>> kv, OutputReceiver<Row> out) {
                    long count = 0L;
                    double sum = 0.0;
                    long maxTs = 0L;
                    for (Row r : kv.getValue()) {
                      count++;
                      sum += r.getDouble("metric_value");
                      maxTs = Math.max(maxTs, r.getInt64("event_ts_ms"));
                    }
                    out.output(
                        BenchmarkRecord.createRow(
                            kv.getKey(), maxTs, count, 0L, sum, (int) count, "s6_sliding_bag"));
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /** S7: 5-hop serial GroupByKey shuffle chain across 4,096 keys in 1m FixedWindows. */
  public static PCollection<Row> applyS7FiveHopSerialShuffle(
      PCollection<Row> input, long windowSec, int hops) {
    int numHops = Math.max(1, hops);
    PCollection<Row> current =
        input.apply(
            "S7/FixedWindow",
            Window.into(FixedWindows.of(Duration.standardSeconds(Math.max(1L, windowSec)))));

    for (int hop = 1; hop <= numHops; hop++) {
      final int hopIdx = hop;
      current =
          current
              .apply(
                  "S7/Hop" + hopIdx + "_ReKey",
                  ParDo.of(
                      new DoFn<Row, KV<String, Row>>() {
                        @ProcessElement
                        public void processElement(
                            @Element Row r, OutputReceiver<KV<String, Row>> out) {
                          long h =
                              BenchmarkRecord.splitMix64(
                                  BenchmarkRecord.hashString(r.getString("record_key")) + hopIdx);
                          String k = "h" + hopIdx + "_" + Math.floorMod(h, 4096L);
                          out.output(KV.of(k, r));
                        }
                      }))
              .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
              .apply("S7/Hop" + hopIdx + "_GroupByKey", GroupByKey.create())
              .apply(
                  "S7/Hop" + hopIdx + "_Unwrap",
                  ParDo.of(
                      new DoFn<KV<String, Iterable<Row>>, Row>() {
                        @ProcessElement
                        public void processElement(
                            @Element KV<String, Iterable<Row>> kv, OutputReceiver<Row> out) {
                          for (Row r : kv.getValue()) {
                            out.output(r);
                          }
                        }
                      }))
              .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
    }
    return current;
  }

  /** Stateful ValueState RMW DoFn holding 1 KB per-key state and flushing at window end. */
  static final class ValueStateRmwDoFn extends DoFn<KV<String, Row>, Row> {
    @StateId("acc_row")
    private final StateSpec<ValueState<Row>> accRowSpec =
        StateSpecs.value(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    @TimerId("window_end")
    private final TimerSpec windowEndSpec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    @ProcessElement
    public void processElement(
        @Element KV<String, Row> elem,
        BoundedWindow window,
        @StateId("acc_row") ValueState<Row> state,
        @TimerId("window_end") Timer endTimer) {
      Row incoming = elem.getValue();
      Row prev = state.read();
      if (prev == null) {
        state.write(incoming);
        endTimer.set(window.maxTimestamp());
      } else {
        Row updated =
            BenchmarkRecord.createRow(
                elem.getKey(),
                Math.max(prev.getInt64("event_ts_ms"), incoming.getInt64("event_ts_ms")),
                prev.getInt64("customer_id") + 1L,
                incoming.getInt64("item_id"),
                prev.getDouble("metric_value") + incoming.getDouble("metric_value"),
                incoming.getInt32("category"),
                incoming.getString("payload"));
        state.write(updated);
      }
    }

    @OnTimer("window_end")
    public void onWindowEnd(@StateId("acc_row") ValueState<Row> state, OutputReceiver<Row> out) {
      Row finalRow = state.read();
      if (finalRow != null) {
        out.output(finalRow);
        state.clear();
      }
    }
  }

  /** Stateful MapState DoFn exercising 100 subkeys per key inside 2m FixedWindows. */
  public static final class MapStateSubkeyDoFn extends DoFn<KV<String, Row>, Row> {
    private final int subkeysPerKey;

    @StateId("subkey_map")
    private final StateSpec<MapState<String, Double>> subkeyMapSpec =
        StateSpecs.map(StringUtf8Coder.of(), DoubleCoder.of());

    @StateId("last_key")
    private final StateSpec<ValueState<String>> lastKeySpec =
        StateSpecs.value(StringUtf8Coder.of());

    @TimerId("flush")
    private final TimerSpec flushSpec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    public MapStateSubkeyDoFn(int subkeysPerKey) {
      this.subkeysPerKey = subkeysPerKey;
    }

    @ProcessElement
    public void processElement(
        @Element KV<String, Row> elem,
        BoundedWindow window,
        @StateId("subkey_map") MapState<String, Double> mapState,
        @StateId("last_key") ValueState<String> lastKey,
        @TimerId("flush") Timer flushTimer) {
      Row r = elem.getValue();
      if (lastKey.read() == null) {
        lastKey.write(elem.getKey());
        flushTimer.set(window.maxTimestamp());
      }
      int sk =
          (int) Math.floorMod(r.getInt64("item_id") + r.getInt32("category"), (long) subkeysPerKey);
      String subkey = "sk_" + sk;
      Double prev = mapState.get(subkey).read();
      mapState.put(subkey, (prev == null ? 0.0 : prev) + r.getDouble("metric_value"));
    }

    @OnTimer("flush")
    public void onFlush(
        @StateId("subkey_map") MapState<String, Double> mapState,
        @StateId("last_key") ValueState<String> lastKey,
        OutputReceiver<Row> out) {
      String key = lastKey.read();
      if (key == null) {
        return;
      }
      double sum = 0.0;
      int activeSubkeys = 0;
      for (Map.Entry<String, Double> e : mapState.entries().read()) {
        sum += e.getValue();
        activeSubkeys++;
      }
      out.output(
          BenchmarkRecord.createRow(
              key, System.currentTimeMillis(), activeSubkeys, 0L, sum, activeSubkeys, "mapstate"));
      mapState.clear();
      lastKey.clear();
    }
  }
}
