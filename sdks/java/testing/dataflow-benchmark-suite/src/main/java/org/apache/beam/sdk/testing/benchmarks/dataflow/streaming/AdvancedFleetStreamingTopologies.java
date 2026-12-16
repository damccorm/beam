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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.coders.BooleanCoder;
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
import org.apache.beam.sdk.testing.benchmarks.dataflow.batch.CoreEngineBatchTopologies;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.GroupIntoBatches;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Partition;
import org.apache.beam.sdk.transforms.Redistribute;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.Sessions;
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
 * Advanced production fleet streaming topologies S15 through S21: S15 (Skewed dynamic BQ
 * destinations w/ AutoSharding), S16 (1m FixedWindow 32-shard Parquet WriteFiles), S17 (3m
 * SessionWindows BagState accumulation under diurnal autoscaling), S18 (8-way Redistribute DeMuxer
 * fan-out: 6x Pub/Sub + 2x BQ ALO), S19 (Dual-stream 2m FixedWindow CoGroupByKey join), S20 (60s
 * TTL ValueState dedup + duplicate DLQ + 40-round SHA-256 CPU burn), S21 (Deep 5-boundary mixed
 * enterprise stateful DAG).
 */
@SuppressWarnings({"nullness"})
public final class AdvancedFleetStreamingTopologies {

  public static final TupleTag<Row> MAIN_TAG = new TupleTag<Row>() {};
  public static final TupleTag<Row> DLQ_TAG = new TupleTag<Row>() {};

  private AdvancedFleetStreamingTopologies() {}

  /** S15: Prepare records for skewed 50/25/15/7/3% dynamic BigQuery destination routing. */
  public static PCollection<Row> applyS15DynamicDestPrep(PCollection<Row> input) {
    return input
        .apply(
            "S15/AnnotateSkewedDest",
            ParDo.of(
                new DoFn<Row, Row>() {
                  @ProcessElement
                  public void processElement(@Element Row r, OutputReceiver<Row> out) {
                    int pct =
                        (int)
                            Math.floorMod(
                                BenchmarkRecord.hashString(r.getString("record_key")), 100L);
                    int dest = pct < 50 ? 0 : pct < 75 ? 1 : pct < 90 ? 2 : pct < 97 ? 3 : 4;
                    out.output(
                        BenchmarkRecord.createRow(
                            r.getString("record_key"),
                            r.getInt64("event_ts_ms"),
                            r.getInt64("customer_id"),
                            r.getInt64("item_id"),
                            r.getDouble("metric_value"),
                            dest,
                            r.getString("payload")));
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /** S16: Window input into 1m FixedWindows ahead of 32-shard Parquet WriteFiles. */
  public static PCollection<Row> applyS16WindowedFilePrep(PCollection<Row> input, long windowSec) {
    return input
        .apply(
            "S16/FixedWindow",
            Window.into(FixedWindows.of(Duration.standardSeconds(Math.max(1L, windowSec)))))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /** S17: 3m-gap SessionWindows GroupByKey BagState accumulation. */
  public static PCollection<Row> applyS17SessionWindowsBagState(
      PCollection<Row> input, long sessionGapSec) {
    return input
        .apply(
            "S17/SessionWindows",
            Window.into(
                Sessions.withGapDuration(Duration.standardSeconds(Math.max(1L, sessionGapSec)))))
        .apply(
            "S17/KeyByRecordKey",
            MapElements.into(
                    TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                .via(r -> KV.of(r.getString("record_key"), r)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .apply("S17/SessionBagGroupByKey", GroupByKey.create())
        .apply(
            "S17/EmitSessionBagSummary",
            ParDo.of(
                new DoFn<KV<String, Iterable<Row>>, Row>() {
                  @ProcessElement
                  public void processElement(
                      @Element KV<String, Iterable<Row>> kv, OutputReceiver<Row> out) {
                    long count = 0L;
                    double sum = 0.0;
                    long maxTs = 0L;
                    String lastPayload = "";
                    for (Row r : kv.getValue()) {
                      count++;
                      sum += r.getDouble("metric_value");
                      maxTs = Math.max(maxTs, r.getInt64("event_ts_ms"));
                      lastPayload = r.getString("payload");
                    }
                    out.output(
                        BenchmarkRecord.createRow(
                            kv.getKey(),
                            maxTs,
                            count,
                            0L,
                            sum,
                            (int) count,
                            lastPayload.substring(0, Math.min(256, lastPayload.length()))));
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /** S18: 8-way Redistribute DeMuxer fan-out (1,024 keys per branch = 8,192 keys total). */
  public static List<PCollection<Row>> applyS18EightWayDeMuxer(
      PCollection<Row> input, int numBranches, int keysPerBranch) {
    int branches = Math.max(2, numBranches);
    int kpb = Math.max(1, keysPerBranch);
    PCollectionList<Row> partitioned =
        input.apply(
            "S18/Partition8Way",
            Partition.of(
                branches,
                (row, n) ->
                    (int)
                        Math.floorMod(
                            BenchmarkRecord.hashString(row.getString("record_key")), (long) n)));

    List<PCollection<Row>> redistributed = new ArrayList<>(branches);
    for (int i = 0; i < branches; i++) {
      final int branchIdx = i;
      PCollection<Row> bOut =
          partitioned
              .get(i)
              .apply(
                  "S18/KeyBranch_" + branchIdx,
                  MapElements.into(
                          TypeDescriptors.kvs(
                              TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                      .via(
                          r ->
                              KV.of(
                                  "b"
                                      + branchIdx
                                      + "_"
                                      + Math.floorMod(
                                          BenchmarkRecord.hashString(r.getString("record_key")),
                                          (long) kpb),
                                  r)))
              .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
              .apply("S18/RedistributeBranch_" + branchIdx, Redistribute.byKey())
              .apply(
                  "S18/UnwrapBranch_" + branchIdx,
                  MapElements.into(TypeDescriptor.of(Row.class)).via(KV::getValue))
              .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
      redistributed.add(bOut);
    }
    return redistributed;
  }

  /** S19: Dual-stream 2m FixedWindow CoGroupByKey BagState join. */
  public static PCollection<Row> applyS19StreamStreamCoGroupByKey(
      PCollection<Row> leftStream, PCollection<Row> rightStream, long windowSec) {
    Duration winDur = Duration.standardSeconds(Math.max(1L, windowSec));
    PCollection<KV<String, Row>> keyedLeft =
        leftStream
            .apply("S19/WindowLeft", Window.into(FixedWindows.of(winDur)))
            .apply(
                "S19/KeyLeft",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getString("record_key"), r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));

    PCollection<KV<String, Row>> keyedRight =
        rightStream
            .apply("S19/WindowRight", Window.into(FixedWindows.of(winDur)))
            .apply(
                "S19/KeyRight",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getString("record_key"), r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));

    TupleTag<Row> lTag = new TupleTag<>();
    TupleTag<Row> rTag = new TupleTag<>();
    return KeyedPCollectionTuple.of(lTag, keyedLeft)
        .and(rTag, keyedRight)
        .apply("S19/CoGroupByKey", CoGroupByKey.create())
        .apply(
            "S19/EmitJoinedRows",
            ParDo.of(
                new DoFn<KV<String, CoGbkResult>, Row>() {
                  @ProcessElement
                  public void processElement(
                      @Element KV<String, CoGbkResult> kv, OutputReceiver<Row> out) {
                    long lCnt = 0L;
                    long rCnt = 0L;
                    double sum = 0.0;
                    long maxTs = 0L;
                    for (Row l : kv.getValue().getAll(lTag)) {
                      lCnt++;
                      sum += l.getDouble("metric_value");
                      maxTs = Math.max(maxTs, l.getInt64("event_ts_ms"));
                    }
                    for (Row r : kv.getValue().getAll(rTag)) {
                      rCnt++;
                      sum += r.getDouble("metric_value");
                      maxTs = Math.max(maxTs, r.getInt64("event_ts_ms"));
                    }
                    out.output(
                        BenchmarkRecord.createRow(
                            kv.getKey(),
                            maxTs,
                            lCnt,
                            rCnt,
                            sum,
                            (int) (lCnt + rCnt),
                            "s19_join_l=" + lCnt + "_r=" + rCnt));
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /**
   * S20: Stateful 60s TTL ValueState deduplication (duplicates routed to DLQ) -> Redistribute ->
   * 40-round SHA-256 compute-heavy ParDo.
   */
  public static PCollectionTuple applyS20TtlDedupAndSha256(
      PCollection<Row> input, long ttlSec, int sha256Rounds) {
    int rounds = Math.max(1, sha256Rounds);
    PCollectionTuple deduped =
        input
            .apply("S20/GlobalWindow", Window.into(new GlobalWindows()))
            .apply(
                "S20/KeyByRecordKey",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getString("record_key"), r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply(
                "S20/StatefulTtlDedup",
                ParDo.of(new StatefulTtlDedupDoFn(Math.max(1L, ttlSec)))
                    .withOutputTags(MAIN_TAG, TupleTagList.of(DLQ_TAG)));

    PCollection<Row> hashed =
        deduped
            .get(MAIN_TAG)
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA))
            .apply("S20/RedistributeSurvivors", Redistribute.arbitrarily())
            .apply(
                "S20/ComputeHeavySha256",
                ParDo.of(
                    new DoFn<Row, Row>() {
                      @ProcessElement
                      public void processElement(@Element Row r, OutputReceiver<Row> out) {
                        String digest =
                            BenchmarkRecord.sha256Rounds(
                                (r.getString("record_key") + ":" + r.getString("payload"))
                                    .getBytes(StandardCharsets.UTF_8),
                                rounds);
                        out.output(
                            BenchmarkRecord.createRow(
                                r.getString("record_key"),
                                r.getInt64("event_ts_ms"),
                                r.getInt64("customer_id"),
                                r.getInt64("item_id"),
                                r.getDouble("metric_value"),
                                r.getInt32("category"),
                                digest));
                      }
                    }))
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    return PCollectionTuple.of(MAIN_TAG, hashed)
        .and(DLQ_TAG, deduped.get(DLQ_TAG).setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));
  }

  /**
   * S21: Deep 5-boundary mixed enterprise stateful DAG: (1) Periodic side-input enrichment + 1% DLQ
   * (2) 100-subkey MapState RMW (3) Redistribute shuffle (4) 1m FixedWindow Combine.perKey (5)
   * GroupIntoBatches(50, 500ms)
   */
  public static PCollectionTuple applyS21DeepFiveBoundaryDag(
      PCollection<Row> input,
      PCollectionView<Map<String, String>> lookupView,
      int mapSubkeys,
      long combineWindowSec,
      int batchSize,
      long maxBufferMs,
      double dlqRate) {
    // Boundary 1: Periodic side-input enrichment + 1% DLQ
    PCollectionTuple enriched =
        input.apply(
            "S21/B1_SideInputEnrich",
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
                            ref != null ? ref.getOrDefault(r.getString("record_key"), "ok") : "ok";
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

    // Boundary 2: 100-subkey MapState RMW
    PCollection<Row> afterMapState =
        enriched
            .get(MAIN_TAG)
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA))
            .apply(
                "S21/B2_WindowForMapState",
                Window.into(
                    FixedWindows.of(Duration.standardSeconds(Math.max(1L, combineWindowSec)))))
            .apply(
                "S21/B2_KeyMapState",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getString("record_key"), r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply(
                "S21/B2_MapStateDoFn",
                ParDo.of(new CoreStreamingTopologies.MapStateSubkeyDoFn(Math.max(1, mapSubkeys))))
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    // Boundary 3: Redistribute shuffle
    PCollection<Row> afterRedistribute =
        afterMapState
            .apply("S21/B3_Redistribute", Redistribute.arbitrarily())
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    // Boundary 4: 1m FixedWindow Combine.perKey
    PCollection<Row> afterCombine =
        afterRedistribute
            .apply(
                "S21/B4_FixedWindow",
                Window.into(
                    FixedWindows.of(Duration.standardSeconds(Math.max(1L, combineWindowSec)))))
            .apply(
                "S21/B4_KeyCombine",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(
                        r ->
                            KV.of(
                                "c_"
                                    + Math.floorMod(
                                        BenchmarkRecord.hashString(r.getString("record_key")),
                                        100_000L),
                                r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply(
                "S21/B4_CombinePerKey",
                Combine.perKey(new CoreEngineBatchTopologies.MetricStatsCombineFn()))
            .apply(
                "S21/B4_StatsToRow",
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
                                "s21_comb"));
                      }
                    }))
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    // Boundary 5: GroupIntoBatches(50, 500ms)
    PCollection<Row> batched =
        afterCombine
            .apply(
                "S21/B5_AssignBatchShard",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(
                        r ->
                            KV.of(
                                "g_"
                                    + Math.floorMod(
                                        BenchmarkRecord.hashString(r.getString("record_key")),
                                        1024L),
                                r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply(
                "S21/B5_GroupIntoBatches",
                GroupIntoBatches.<String, Row>ofSize(Math.max(1, batchSize))
                    .withMaxBufferingDuration(Duration.millis(Math.max(10L, maxBufferMs))))
            .apply(
                "S21/B5_FlattenBatches",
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

    return PCollectionTuple.of(MAIN_TAG, batched)
        .and(DLQ_TAG, enriched.get(DLQ_TAG).setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));
  }

  static final class StatefulTtlDedupDoFn extends DoFn<KV<String, Row>, Row> {
    private final long ttlSec;

    @StateId("seen")
    private final StateSpec<ValueState<Boolean>> seenSpec = StateSpecs.value(BooleanCoder.of());

    @TimerId("expiry")
    private final TimerSpec expirySpec = TimerSpecs.timer(TimeDomain.PROCESSING_TIME);

    StatefulTtlDedupDoFn(long ttlSec) {
      this.ttlSec = ttlSec;
    }

    @ProcessElement
    public void processElement(
        @Element KV<String, Row> elem,
        @StateId("seen") ValueState<Boolean> seen,
        @TimerId("expiry") Timer expiry,
        MultiOutputReceiver out) {
      if (Boolean.TRUE.equals(seen.read())) {
        out.get(DLQ_TAG).output(elem.getValue());
      } else {
        seen.write(Boolean.TRUE);
        expiry.offset(Duration.standardSeconds(ttlSec)).setRelative();
        out.get(MAIN_TAG).output(elem.getValue());
      }
    }

    @OnTimer("expiry")
    public void onExpiry(@StateId("seen") ValueState<Boolean> seen) {
      seen.clear();
    }
  }
}
