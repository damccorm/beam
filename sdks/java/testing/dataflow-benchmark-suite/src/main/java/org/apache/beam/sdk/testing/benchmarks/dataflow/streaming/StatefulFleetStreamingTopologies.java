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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.state.Timer;
import org.apache.beam.sdk.state.TimerSpec;
import org.apache.beam.sdk.state.TimerSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.testing.benchmarks.dataflow.BenchmarkRecord;
import org.apache.beam.sdk.testing.benchmarks.dataflow.MockRpcEnrichmentService;
import org.apache.beam.sdk.testing.benchmarks.dataflow.batch.CoreEngineBatchTopologies;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.GroupIntoBatches;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Redistribute;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.AfterProcessingTime;
import org.apache.beam.sdk.transforms.windowing.AfterWatermark;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.SlidingWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.joda.time.Duration;

/**
 * Production fleet streaming topologies S8 through S14: S8 (Periodic side input + 1m FixedWindow
 * Combine + 1% DLQ), S9 (Hot/cold split Combine 16x salt + 3-family cold ValueState -> 4x BQ ALO),
 * S10 (Early 15s / watermark / late 6m allowed-lateness Combine), S11 (Unbounded SDF Kafka ->
 * Redistribute 4096 buckets), S12 (6 parallel 2KB ValueState entity branches w/ 60s flush timer),
 * S13 (5m/1m SlidingWindows -> 3-way heterogeneous multi-sink fan-out), S14 (GroupIntoBatches(50,
 * 500ms) + 15ms mock RPC + 2% DLQ).
 */
@SuppressWarnings({"nullness"})
public final class StatefulFleetStreamingTopologies {

  public static final TupleTag<Row> MAIN_TAG = new TupleTag<Row>() {};
  public static final TupleTag<Row> DLQ_TAG = new TupleTag<Row>() {};
  public static final TupleTag<Row> ALERT_TAG = new TupleTag<Row>() {};
  public static final TupleTag<Row> INSERT_ALL_TAG = new TupleTag<Row>() {};
  public static final TupleTag<Row> ROLLUP_TAG = new TupleTag<Row>() {};

  private StatefulFleetStreamingTopologies() {}

  /** S8: Periodic broadcast side input enrichment + 1% DLQ + 1m FixedWindow Combine.perKey. */
  public static PCollectionTuple applyS8SideInputFixedWindowCombine(
      PCollection<Row> input,
      PCollectionView<Map<String, String>> lookupView,
      long windowSec,
      double dlqRate) {
    PCollectionTuple enriched =
        input.apply(
            "S8/EnrichAndSplitDlq",
            ParDo.of(
                    new DoFn<Row, Row>() {
                      @ProcessElement
                      public void processElement(ProcessContext c, MultiOutputReceiver out) {
                        Row r = c.element();
                        int bucket =
                            (int)
                                Math.floorMod(
                                    BenchmarkRecord.hashString(r.getString("record_key")), 10_000L);
                        if (bucket < (int) Math.round(dlqRate * 10_000.0)) {
                          out.get(DLQ_TAG).output(r);
                          return;
                        }
                        Map<String, String> ref = c.sideInput(lookupView);
                        String val =
                            ref != null
                                ? ref.getOrDefault(r.getString("record_key"), "miss")
                                : "miss";
                        out.get(MAIN_TAG)
                            .output(
                                BenchmarkRecord.createRow(
                                    r.getString("record_key"),
                                    r.getInt64("event_ts_ms"),
                                    r.getInt64("customer_id"),
                                    r.getInt64("item_id"),
                                    r.getDouble("metric_value"),
                                    r.getInt32("category"),
                                    val.substring(0, Math.min(64, val.length()))));
                      }
                    })
                .withSideInputs(lookupView)
                .withOutputTags(MAIN_TAG, TupleTagList.of(DLQ_TAG)));

    PCollection<Row> combined =
        enriched
            .get(MAIN_TAG)
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA))
            .apply(
                "S8/FixedWindow",
                Window.into(FixedWindows.of(Duration.standardSeconds(Math.max(1L, windowSec)))))
            .apply(
                "S8/KeyByRecordKey",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getString("record_key"), r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply(
                "S8/CombinePerKey",
                Combine.perKey(new CoreEngineBatchTopologies.MetricStatsCombineFn()))
            .apply(
                "S8/StatsToRow",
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
                                "s8_comb"));
                      }
                    }))
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    return PCollectionTuple.of(MAIN_TAG, combined)
        .and(DLQ_TAG, enriched.get(DLQ_TAG).setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));
  }

  /**
   * S9: Periodic side input -> Hot/Cold split (16x salted 2-stage hot Combine vs 3-family cold
   * ValueState RMW) -> Flatten -> Redistribute.
   */
  public static PCollection<Row> applyS9HotColdSplitCombine(
      PCollection<Row> input,
      PCollectionView<Map<String, String>> lookupView,
      long windowSec,
      int saltFactor) {
    TupleTag<Row> hotTag = new TupleTag<>();
    TupleTag<Row> coldTag = new TupleTag<>();
    int effSalt = Math.max(2, saltFactor);

    PCollectionTuple split =
        input.apply(
            "S9/EnrichAndHotColdSplit",
            ParDo.of(
                    new DoFn<Row, Row>() {
                      @ProcessElement
                      public void processElement(ProcessContext c, MultiOutputReceiver out) {
                        Row r = c.element();
                        Map<String, String> ref = c.sideInput(lookupView);
                        String prefix =
                            ref != null ? ref.getOrDefault(r.getString("record_key"), "") : "";
                        Row enriched =
                            BenchmarkRecord.createRow(
                                r.getString("record_key"),
                                r.getInt64("event_ts_ms"),
                                r.getInt64("customer_id"),
                                r.getInt64("item_id"),
                                r.getDouble("metric_value"),
                                r.getInt32("category"),
                                prefix.isEmpty() ? r.getString("payload") : prefix);
                        // Route hot keys (hot_* prefix or category 0) to 16x salted hot branch
                        if (r.getString("record_key").startsWith("hot_")
                            || r.getInt32("category") == 0) {
                          out.get(hotTag).output(enriched);
                        } else {
                          out.get(coldTag).output(enriched);
                        }
                      }
                    })
                .withSideInputs(lookupView)
                .withOutputTags(hotTag, TupleTagList.of(coldTag)));

    // Hot branch: 16x AddNonce -> PreCombineHot -> StripNonce -> PostCombine
    PCollection<Row> hotOut =
        split
            .get(hotTag)
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA))
            .apply(
                "S9/HotFixedWindow",
                Window.into(FixedWindows.of(Duration.standardSeconds(Math.max(1L, windowSec)))))
            .apply(
                "S9/AddNonce",
                ParDo.of(
                    new DoFn<Row, KV<String, Row>>() {
                      @ProcessElement
                      public void processElement(
                          @Element Row r, OutputReceiver<KV<String, Row>> out) {
                        int salt =
                            (int)
                                Math.floorMod(
                                    BenchmarkRecord.splitMix64(
                                        r.getInt64("event_ts_ms") + r.getInt64("item_id")),
                                    (long) effSalt);
                        out.output(KV.of(r.getString("record_key") + "#" + salt, r));
                      }
                    }))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply(
                "S9/PreCombineHot",
                Combine.perKey(new CoreEngineBatchTopologies.MetricStatsCombineFn()))
            .apply(
                "S9/StripNonce",
                ParDo.of(
                    new DoFn<KV<String, CoreEngineBatchTopologies.MetricStats>, KV<String, Row>>() {
                      @ProcessElement
                      public void processElement(
                          @Element KV<String, CoreEngineBatchTopologies.MetricStats> kv,
                          OutputReceiver<KV<String, Row>> out) {
                        String rawKey = kv.getKey();
                        int hashPos = rawKey.lastIndexOf('#');
                        String origKey = hashPos > 0 ? rawKey.substring(0, hashPos) : rawKey;
                        CoreEngineBatchTopologies.MetricStats s = kv.getValue();
                        out.output(
                            KV.of(
                                origKey,
                                BenchmarkRecord.createRow(
                                    origKey,
                                    s.maxTsMs,
                                    s.count,
                                    s.sampleItemId,
                                    s.sum,
                                    0,
                                    "hot_pre")));
                      }
                    }))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply(
                "S9/PostCombineHot",
                Combine.perKey(new CoreEngineBatchTopologies.MetricStatsCombineFn()))
            .apply(
                "S9/HotStatsToRow",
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
                                "s9_hot"));
                      }
                    }))
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    // Cold branch: 3 distinct ValueState families per key
    PCollection<Row> coldOut =
        split
            .get(coldTag)
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA))
            .apply(
                "S9/ColdFixedWindow",
                Window.into(FixedWindows.of(Duration.standardSeconds(Math.max(1L, windowSec)))))
            .apply(
                "S9/KeyCold",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getString("record_key"), r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply("S9/ColdThreeFamilyState", ParDo.of(new ThreeFamilyColdStateDoFn()))
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    return PCollectionList.of(hotOut)
        .and(coldOut)
        .apply("S9/FlattenHotCold", Flatten.pCollections())
        .apply("S9/RedistributeOutputs", Redistribute.arbitrarily())
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /**
   * S10: 5m FixedWindows Combine.perKey with 15s early processing-time trigger, watermark trigger,
   * AfterPane.elementCountAtLeast(1) late trigger, discardingFiredPanes(), and 6m allowed lateness.
   */
  public static PCollection<Row> applyS10EarlyOnTimeLateCombine(
      PCollection<Row> input, long windowSec, long earlySec, long allowedLatenessSec) {
    return input
        .apply(
            "S10/WindowWithEarlyAndLateTriggers",
            Window.<Row>into(FixedWindows.of(Duration.standardSeconds(Math.max(10L, windowSec))))
                .triggering(
                    AfterWatermark.pastEndOfWindow()
                        .withEarlyFirings(
                            AfterProcessingTime.pastFirstElementInPane()
                                .plusDelayOf(Duration.standardSeconds(Math.max(1L, earlySec))))
                        .withLateFirings(AfterPane.elementCountAtLeast(1)))
                .withAllowedLateness(Duration.standardSeconds(Math.max(0L, allowedLatenessSec)))
                .discardingFiredPanes())
        .apply(
            "S10/KeyByRecordKey",
            MapElements.into(
                    TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                .via(r -> KV.of(r.getString("record_key"), r)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .apply(
            "S10/CombinePerKey",
            Combine.perKey(new CoreEngineBatchTopologies.MetricStatsCombineFn()))
        .apply(
            "S10/StatsToRow",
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
                            "s10_triggered"));
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /** S11: Unbounded SDF Kafka source to 4,096-bucket Redistribute reshuffle. */
  public static PCollection<Row> applyS11RedistributeEtl(PCollection<Row> input, int buckets) {
    int numBuckets = Math.max(1, buckets);
    return input
        .apply(
            "S11/AssignRedistributeBucket",
            MapElements.into(
                    TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                .via(
                    r ->
                        KV.of(
                            "b_"
                                + Math.floorMod(
                                    BenchmarkRecord.hashString(r.getString("record_key")),
                                    (long) numBuckets),
                            r)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .apply("S11/RedistributeByKey", Redistribute.byKey())
        .apply(
            "S11/DropBucketKey", MapElements.into(TypeDescriptor.of(Row.class)).via(KV::getValue))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /**
   * S12: Fan out each 16 KB record across 6 parallel stateful entity ValueState branches in
   * GlobalWindow with 60s processing-time flush timers, then Flatten.
   */
  public static PCollection<Row> applyS12ParallelStatefulEntities(
      PCollection<Row> input, int numBranches, long flushTimerSec) {
    int branches = Math.max(1, numBranches);
    PCollection<Row> globalInput =
        input.apply("S12/GlobalWindow", Window.into(new GlobalWindows()));
    List<PCollection<Row>> branchOutputs = new ArrayList<>(branches);

    for (int b = 0; b < branches; b++) {
      final int branchId = b;
      PCollection<Row> branchOut =
          globalInput
              .apply(
                  "S12/ProjectEntityBranch_" + branchId,
                  ParDo.of(
                      new DoFn<Row, KV<String, Row>>() {
                        @ProcessElement
                        public void processElement(
                            @Element Row r, OutputReceiver<KV<String, Row>> out) {
                          String entityKey =
                              "e"
                                  + branchId
                                  + "_"
                                  + Math.floorMod(
                                      BenchmarkRecord.splitMix64(
                                          BenchmarkRecord.hashString(r.getString("record_key"))
                                              + branchId),
                                      83_333L);
                          String payload = r.getString("payload");
                          int sliceLen = Math.min(2048, payload.length());
                          int offset =
                              Math.min(branchId * 256, Math.max(0, payload.length() - sliceLen));
                          String slice = payload.substring(offset, offset + sliceLen);
                          out.output(
                              KV.of(
                                  entityKey,
                                  BenchmarkRecord.createRow(
                                      entityKey,
                                      r.getInt64("event_ts_ms"),
                                      r.getInt64("customer_id"),
                                      branchId,
                                      r.getDouble("metric_value"),
                                      branchId,
                                      slice)));
                        }
                      }))
              .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
              .apply(
                  "S12/EntityValueState_" + branchId,
                  ParDo.of(new EntityFlushValueStateDoFn(Math.max(1L, flushTimerSec))))
              .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
      branchOutputs.add(branchOut);
    }

    return PCollectionList.of(branchOutputs)
        .apply("S12/FlattenEntityBranches", Flatten.pCollections())
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /**
   * S13: 5m/1m SlidingWindows Combine.perKey -> 3-way heterogeneous sink fan-out (5% Pub/Sub
   * alerts, legacy BQ Streaming Inserts, and secondary 5m FixedWindow rollup to BQ SWA EO).
   */
  public static PCollectionTuple applyS13SlidingMultiSinkFanout(
      PCollection<Row> input, long windowSec, long slideSec, long rollupWindowSec) {
    PCollection<Row> slidingAgg =
        input
            .apply(
                "S13/SlidingWindows",
                Window.into(
                    SlidingWindows.of(Duration.standardSeconds(Math.max(2L, windowSec)))
                        .every(Duration.standardSeconds(Math.max(1L, slideSec)))))
            .apply(
                "S13/KeyByRecordKey",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getString("record_key"), r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply(
                "S13/SlidingCombine",
                Combine.perKey(new CoreEngineBatchTopologies.MetricStatsCombineFn()))
            .apply(
                "S13/StatsToRow",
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
                                "s13_slide"));
                      }
                    }))
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    // Branch 1: 5% high-risk Pub/Sub alerts
    PCollection<Row> alerts =
        slidingAgg
            .apply(
                "S13/Filter5PctAlerts",
                ParDo.of(
                    new DoFn<Row, Row>() {
                      @ProcessElement
                      public void processElement(@Element Row r, OutputReceiver<Row> out) {
                        if (Math.floorMod(
                                BenchmarkRecord.hashString(r.getString("record_key")), 100L)
                            < 5) {
                          out.output(r);
                        }
                      }
                    }))
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    // Branch 3: Secondary 5m FixedWindow rollup to BQ SWA EO
    PCollection<Row> rollup =
        slidingAgg
            .apply(
                "S13/RollupFixedWindow",
                Window.into(
                    FixedWindows.of(Duration.standardSeconds(Math.max(10L, rollupWindowSec)))))
            .apply(
                "S13/ReKeyRollup",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(
                        r ->
                            KV.of(
                                "rollup_"
                                    + Math.floorMod(
                                        BenchmarkRecord.hashString(r.getString("record_key")),
                                        50_000L),
                                r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply(
                "S13/RollupCombine",
                Combine.perKey(new CoreEngineBatchTopologies.MetricStatsCombineFn()))
            .apply(
                "S13/RollupToRow",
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
                                "s13_rollup"));
                      }
                    }))
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    return PCollectionTuple.of(ALERT_TAG, alerts)
        .and(INSERT_ALL_TAG, slidingAgg)
        .and(ROLLUP_TAG, rollup);
  }

  /** S14: Stateful GroupIntoBatches(50, 500ms) + 15 ms blocking mock RPC + 2% DLQ. */
  public static PCollectionTuple applyS14GroupIntoBatchesRpc(
      PCollection<Row> input,
      String mockRpcEndpoint,
      long rpcLatencyMs,
      int batchSize,
      long maxBufferMs,
      double dlqRate) {
    int dlqPct = Math.max(0, (int) Math.round(dlqRate * 100.0));
    MockRpcEnrichmentService.Client rpcClient =
        new MockRpcEnrichmentService.Client(mockRpcEndpoint, rpcLatencyMs, dlqPct, 0);

    PCollectionTuple result =
        input
            .apply(
                "S14/AssignShardKey",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(
                        r ->
                            KV.of(
                                "s_"
                                    + Math.floorMod(
                                        BenchmarkRecord.hashString(r.getString("record_key")),
                                        4096L),
                                r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply(
                "S14/GroupIntoBatches",
                GroupIntoBatches.<String, Row>ofSize(Math.max(1, batchSize))
                    .withMaxBufferingDuration(Duration.millis(Math.max(10L, maxBufferMs))))
            .apply(
                "S14/CallBlockingMockRpc",
                ParDo.of(
                        new DoFn<KV<String, Iterable<Row>>, Row>() {
                          @ProcessElement
                          public void processElement(
                              @Element KV<String, Iterable<Row>> kv, MultiOutputReceiver out) {
                            List<Row> batch = new ArrayList<>();
                            List<String> keys = new ArrayList<>();
                            for (Row r : kv.getValue()) {
                              batch.add(r);
                              keys.add(r.getString("record_key"));
                            }
                            List<MockRpcEnrichmentService.Outcome> outcomes =
                                rpcClient.enrichBatch(keys);
                            for (int i = 0; i < batch.size(); i++) {
                              if (outcomes.get(i) == MockRpcEnrichmentService.Outcome.ERROR) {
                                out.get(DLQ_TAG).output(batch.get(i));
                              } else {
                                out.get(MAIN_TAG).output(batch.get(i));
                              }
                            }
                          }
                        })
                    .withOutputTags(MAIN_TAG, TupleTagList.of(DLQ_TAG)));

    return PCollectionTuple.of(
            MAIN_TAG, result.get(MAIN_TAG).setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .and(DLQ_TAG, result.get(DLQ_TAG).setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));
  }

  /** Cold branch DoFn reading/writing 3 distinct ValueState families per key (S9). */
  static final class ThreeFamilyColdStateDoFn extends DoFn<KV<String, Row>, Row> {
    @StateId("family_a")
    private final StateSpec<ValueState<Row>> famASpec =
        StateSpecs.value(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    @StateId("family_b")
    private final StateSpec<ValueState<String>> famBSpec = StateSpecs.value(StringUtf8Coder.of());

    @StateId("family_c")
    private final StateSpec<ValueState<String>> famCSpec = StateSpecs.value(StringUtf8Coder.of());

    @ProcessElement
    public void processElement(
        @Element KV<String, Row> elem,
        @StateId("family_a") ValueState<Row> famA,
        @StateId("family_b") ValueState<String> famB,
        @StateId("family_c") ValueState<String> famC,
        OutputReceiver<Row> out) {
      Row incoming = elem.getValue();
      Row prevA = famA.read();
      String prevB = famB.read();
      String prevC = famC.read();

      double sum =
          incoming.getDouble("metric_value")
              + (prevA != null ? prevA.getDouble("metric_value") : 0.0);
      Row updated =
          BenchmarkRecord.createRow(
              elem.getKey(),
              incoming.getInt64("event_ts_ms"),
              (prevA != null ? prevA.getInt64("customer_id") : 0L) + 1L,
              incoming.getInt64("item_id"),
              sum,
              incoming.getInt32("category"),
              "cold_f="
                  + (prevB == null ? 0 : prevB.length())
                  + ":"
                  + (prevC == null ? 0 : prevC.length()));
      famA.write(updated);
      famB.write(
          incoming
              .getString("payload")
              .substring(0, Math.min(128, incoming.getString("payload").length())));
      famC.write(Long.toHexString(incoming.getInt64("event_ts_ms")));
      out.output(updated);
    }
  }

  /** GlobalWindow entity ValueState DoFn flushing periodically via processing-time timer (S12). */
  static final class EntityFlushValueStateDoFn extends DoFn<KV<String, Row>, Row> {
    private final long flushSec;

    @StateId("entity_state")
    private final StateSpec<ValueState<Row>> entitySpec =
        StateSpecs.value(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    @StateId("count_state")
    private final StateSpec<ValueState<String>> countSpec = StateSpecs.value(StringUtf8Coder.of());

    @TimerId("flush_timer")
    private final TimerSpec flushTimerSpec = TimerSpecs.timer(TimeDomain.PROCESSING_TIME);

    EntityFlushValueStateDoFn(long flushSec) {
      this.flushSec = flushSec;
    }

    @ProcessElement
    public void processElement(
        @Element KV<String, Row> elem,
        @StateId("entity_state") ValueState<Row> state,
        @StateId("count_state") ValueState<String> countState,
        @TimerId("flush_timer") Timer flushTimer,
        OutputReceiver<Row> out) {
      Row incoming = elem.getValue();
      Row prev = state.read();
      int count = countState.read() == null ? 0 : Integer.parseInt(countState.read());
      if (prev == null) {
        flushTimer.offset(Duration.standardSeconds(flushSec)).setRelative();
      }
      count++;
      Row merged =
          BenchmarkRecord.createRow(
              elem.getKey(),
              incoming.getInt64("event_ts_ms"),
              count,
              incoming.getInt64("item_id"),
              (prev != null ? prev.getDouble("metric_value") : 0.0)
                  + incoming.getDouble("metric_value"),
              incoming.getInt32("category"),
              incoming.getString("payload"));
      if (count >= 8) {
        out.output(merged);
        state.clear();
        countState.clear();
      } else {
        state.write(merged);
        countState.write(Integer.toString(count));
      }
    }

    @OnTimer("flush_timer")
    public void onFlush(
        @StateId("entity_state") ValueState<Row> state,
        @StateId("count_state") ValueState<String> countState,
        OutputReceiver<Row> out) {
      Row r = state.read();
      if (r != null) {
        out.output(r);
        state.clear();
        countState.clear();
      }
    }
  }
}
