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
package org.apache.beam.sdk.testing.benchmarks.dataflow.batch;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.testing.benchmarks.dataflow.BenchmarkRecord;
import org.apache.beam.sdk.testing.benchmarks.dataflow.MockRpcEnrichmentService;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupIntoBatches;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.beam.sdk.values.TypeDescriptors;

/**
 * Connector-centric batch topologies: B9 (Bulk Bigtable scan + Avro CoGBK + large row mutations +
 * Pub/Sub audit + DLQ), B11 (Hybrid SMB 0-shuffle co-read + View.asMap enrichment + downstream
 * Combine shuffle), B17 (View.asSingleton config + Reshuffle + GroupIntoBatches(50) + mock RPC +
 * 3-way fan-out).
 */
@SuppressWarnings({"nullness"})
public final class ConnectorBatchTopologies {

  public static final TupleTag<Row> PRIMARY_TAG = new TupleTag<Row>() {};
  public static final TupleTag<Row> AUDIT_OR_NOHIT_TAG = new TupleTag<Row>() {};
  public static final TupleTag<Row> DLQ_TAG = new TupleTag<Row>() {};

  private ConnectorBatchTopologies() {}

  /** B9: CoGroupByKey joining Bigtable entities with Avro signals -> mutations + audit + DLQ. */
  public static PCollectionTuple applyB9BigtableBackfillJoin(
      PCollection<Row> btEntities, PCollection<Row> avroSignals, double dlqRate) {
    TupleTag<Row> entityTag = new TupleTag<>();
    TupleTag<Row> signalTag = new TupleTag<>();

    PCollection<KV<String, Row>> keyedEntities =
        btEntities
            .apply(
                "B9/KeyEntities",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getString("record_key"), r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));

    PCollection<KV<String, Row>> keyedSignals =
        avroSignals
            .apply(
                "B9/KeySignals",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getString("record_key"), r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));

    PCollectionTuple result =
        KeyedPCollectionTuple.of(entityTag, keyedEntities)
            .and(signalTag, keyedSignals)
            .apply("B9/CoGroupByKey", CoGroupByKey.create())
            .apply(
                "B9/BuildRowMutationsAndFanout",
                ParDo.of(
                        new DoFn<KV<String, CoGbkResult>, Row>() {
                          @ProcessElement
                          public void processElement(
                              @Element KV<String, CoGbkResult> kv, MultiOutputReceiver out) {
                            String key = kv.getKey();
                            StringBuilder mutationBuf = new StringBuilder();
                            double metricSum = 0.0;
                            long maxTs = 0L;
                            long custId = 0L;
                            for (Row e : kv.getValue().getAll(entityTag)) {
                              metricSum += e.getDouble("metric_value");
                              maxTs = Math.max(maxTs, e.getInt64("event_ts_ms"));
                              custId = e.getInt64("customer_id");
                              if (mutationBuf.length() < 65536) {
                                mutationBuf.append(e.getString("payload"));
                              }
                            }
                            int sigCount = 0;
                            for (Row s : kv.getValue().getAll(signalTag)) {
                              sigCount++;
                              metricSum += s.getDouble("metric_value");
                              maxTs = Math.max(maxTs, s.getInt64("event_ts_ms"));
                              if (mutationBuf.length() < 65536) {
                                mutationBuf.append('|').append(s.getString("payload"));
                              }
                            }

                            Row row =
                                BenchmarkRecord.createRow(
                                    key,
                                    maxTs,
                                    custId,
                                    sigCount,
                                    metricSum,
                                    0,
                                    mutationBuf.toString());

                            int pct = (int) Math.floorMod(BenchmarkRecord.hashString(key), 10_000L);
                            if (pct < (int) Math.round(dlqRate * 10_000.0)) {
                              out.get(DLQ_TAG).output(row);
                            } else {
                              out.get(PRIMARY_TAG).output(row);
                              // Audit summary event
                              out.get(AUDIT_OR_NOHIT_TAG)
                                  .output(
                                      BenchmarkRecord.createRow(
                                          key,
                                          maxTs,
                                          custId,
                                          sigCount,
                                          metricSum,
                                          1,
                                          "audit_sig_cnt=" + sigCount));
                            }
                          }
                        })
                    .withOutputTags(PRIMARY_TAG, TupleTagList.of(AUDIT_OR_NOHIT_TAG).and(DLQ_TAG)));

    return PCollectionTuple.of(
            PRIMARY_TAG, result.get(PRIMARY_TAG).setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .and(
            AUDIT_OR_NOHIT_TAG,
            result.get(AUDIT_OR_NOHIT_TAG).setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .and(DLQ_TAG, result.get(DLQ_TAG).setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));
  }

  /**
   * B11: Hybrid SMB join enrichment (View.asMap side input) followed by downstream Combine.perKey
   * shuffle.
   */
  public static PCollection<Row> applyB11HybridSmbPostMerge(
      PCollection<Row> smbMerged, PCollection<Row> lookupAvro) {
    PCollectionView<Map<String, String>> lookupView =
        lookupAvro
            .apply(
                "B11/BuildLookupKv",
                MapElements.into(
                        TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptors.strings()))
                    .via(r -> KV.of(r.getString("record_key"), r.getString("payload"))))
            .apply("B11/DedupLookup", Combine.perKey((a, b) -> a))
            .apply("B11/BroadcastLookupMap", View.asMap());

    PCollection<Row> enriched =
        smbMerged
            .apply(
                "B11/EnrichWithSideInput",
                ParDo.of(
                        new DoFn<Row, Row>() {
                          @ProcessElement
                          public void processElement(ProcessContext c) {
                            Row r = c.element();
                            Map<String, String> map = c.sideInput(lookupView);
                            String extra = map.getOrDefault(r.getString("record_key"), "default");
                            String aggKey =
                                "cat_"
                                    + r.getInt32("category")
                                    + "_"
                                    + (r.getInt64("customer_id") % 10_000L);
                            c.output(
                                BenchmarkRecord.createRow(
                                    aggKey,
                                    r.getInt64("event_ts_ms"),
                                    r.getInt64("customer_id"),
                                    r.getInt64("item_id"),
                                    r.getDouble("metric_value"),
                                    r.getInt32("category"),
                                    extra.substring(0, Math.min(64, extra.length()))));
                          }
                        })
                    .withSideInputs(lookupView))
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    return CoreEngineBatchTopologies.applyB3CombinePerKey(enriched, 0, "B11/Combine");
  }

  /**
   * B17: Batched external RPC enrichment (1 MB View.asSingleton config -> Reshuffle ->
   * GroupIntoBatches(50) -> 10 ms mock RPC -> 3-way Success/No-Hit/DLQ fan-out).
   */
  public static PCollectionTuple applyB17BatchedRpcEnrichment(
      PCollection<Row> input, String mockRpcEndpoint, long rpcLatencyMs, int batchSize) {
    int effBatchSize = Math.max(1, batchSize);
    // 1 MB singleton auth/keyset configuration broadcast
    String configBlob = BenchmarkRecord.makePayload(17L, 1024 * 1024);
    PCollectionView<String> configView =
        input
            .getPipeline()
            .apply("B17/Create1MBConfig", Create.of(configBlob))
            .apply("B17/BroadcastConfigSingleton", View.asSingleton());

    MockRpcEnrichmentService.Client rpcClient =
        new MockRpcEnrichmentService.Client(mockRpcEndpoint, rpcLatencyMs, 1, 5);

    PCollectionTuple result =
        input
            .apply("B17/ReshuffleFusionBreak", Reshuffle.viaRandomKey())
            .apply(
                "B17/AssignBatchShard",
                ParDo.of(
                    new DoFn<Row, KV<String, Row>>() {
                      @ProcessElement
                      public void processElement(
                          @Element Row r, OutputReceiver<KV<String, Row>> out) {
                        String shard =
                            "shard_"
                                + Math.floorMod(
                                    BenchmarkRecord.hashString(r.getString("record_key")), 256L);
                        out.output(KV.of(shard, r));
                      }
                    }))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply("B17/GroupIntoBatches", GroupIntoBatches.ofSize(effBatchSize))
            .apply(
                "B17/InvokeBatchedRpc",
                ParDo.of(
                        new DoFn<KV<String, Iterable<Row>>, Row>() {
                          @ProcessElement
                          public void processElement(ProcessContext c, MultiOutputReceiver out) {
                            String cfg = c.sideInput(configView);
                            int cfgLen = cfg != null ? cfg.length() : 0;
                            List<Row> batch = new ArrayList<>();
                            List<String> keys = new ArrayList<>();
                            for (Row r : c.element().getValue()) {
                              batch.add(r);
                              keys.add(r.getString("record_key"));
                            }
                            List<MockRpcEnrichmentService.Outcome> outcomes =
                                rpcClient.enrichBatch(keys);
                            for (int i = 0; i < batch.size(); i++) {
                              Row r = batch.get(i);
                              MockRpcEnrichmentService.Outcome outcome = outcomes.get(i);
                              Row tagged =
                                  BenchmarkRecord.createRow(
                                      r.getString("record_key"),
                                      r.getInt64("event_ts_ms"),
                                      r.getInt64("customer_id"),
                                      r.getInt64("item_id"),
                                      r.getDouble("metric_value"),
                                      r.getInt32("category"),
                                      outcome.name() + ":cfg=" + cfgLen);
                              if (outcome == MockRpcEnrichmentService.Outcome.ERROR) {
                                out.get(DLQ_TAG).output(tagged);
                              } else if (outcome == MockRpcEnrichmentService.Outcome.NO_HIT) {
                                out.get(AUDIT_OR_NOHIT_TAG).output(tagged);
                              } else {
                                out.get(PRIMARY_TAG).output(tagged);
                              }
                            }
                          }
                        })
                    .withSideInputs(configView)
                    .withOutputTags(PRIMARY_TAG, TupleTagList.of(AUDIT_OR_NOHIT_TAG).and(DLQ_TAG)));

    return PCollectionTuple.of(
            PRIMARY_TAG, result.get(PRIMARY_TAG).setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .and(
            AUDIT_OR_NOHIT_TAG,
            result.get(AUDIT_OR_NOHIT_TAG).setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .and(DLQ_TAG, result.get(DLQ_TAG).setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));
  }
}
