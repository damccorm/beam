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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.testing.benchmarks.dataflow.BenchmarkRecord;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Distinct;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.Min;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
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

/**
 * Analytical production fleet batch topologies: B5 (Exact + MinHash LSH dedup), B7 (Deep multi-join
 * DAG), B8 (3-way CoGBK), B10 (Multi-source Flatten + multi-sink + DLQ), B13 (Bloom-filter join +
 * extreme fan-in), B15 (12-round iterative fixed-point graph loop), B16 (Zero-shuffle side-input
 * hash join).
 */
@SuppressWarnings({"nullness"})
public final class AnalyticalBatchTopologies {

  public static final TupleTag<Row> MAIN_TAG = new TupleTag<Row>() {};
  public static final TupleTag<Row> SECONDARY_TAG = new TupleTag<Row>() {};
  public static final TupleTag<Row> DLQ_TAG = new TupleTag<Row>() {};

  private AnalyticalBatchTopologies() {}

  /**
   * B5: Deep multi-stage high-cardinality self-dedup (Exact + LSH MinHash: 128 signatures, 16 bands
   * x 8 rows, multi-stage band GBKs, CoGroupByKey decision join, canonical filter).
   */
  public static PCollection<Row> applyB5ExactAndLshDedup(
      PCollection<Row> docs, int minHashSize, int lshBands) {
    int bands = Math.max(4, lshBands);
    int sigSize = Math.max(bands, minHashSize);
    int rowsPerBand = Math.max(1, sigSize / bands);

    // Stage 1: Hash & exact fingerprint GBK
    PCollection<Row> exactDeduped =
        docs.apply(
                "B5/ExactFingerprint",
                ParDo.of(
                    new DoFn<Row, KV<String, Row>>() {
                      @ProcessElement
                      public void processElement(
                          @Element Row r, OutputReceiver<KV<String, Row>> out) {
                        String fp =
                            Long.toHexString(BenchmarkRecord.hashString(r.getString("payload")));
                        out.output(KV.of(fp, r));
                      }
                    }))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply("B5/Stage1_ExactGBK", GroupByKey.create())
            .apply(
                "B5/PickExactCanonical",
                ParDo.of(
                    new DoFn<KV<String, Iterable<Row>>, Row>() {
                      @ProcessElement
                      public void processElement(
                          @Element KV<String, Iterable<Row>> kv, OutputReceiver<Row> out) {
                        Row canonical = null;
                        for (Row r : kv.getValue()) {
                          if (canonical == null
                              || r.getString("record_key")
                                      .compareTo(canonical.getString("record_key"))
                                  < 0) {
                            canonical = r;
                          }
                        }
                        if (canonical != null) {
                          out.output(canonical);
                        }
                      }
                    }))
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    // Stages 2..9: Multi-stage LSH band GBKs grouped into 4 band waves to create deep serial stages
    PCollection<KV<String, String>> docToCluster =
        exactDeduped
            .apply(
                "B5/InitClusterMap",
                MapElements.into(
                        TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptors.strings()))
                    .via(r -> KV.of(r.getString("record_key"), r.getString("record_key"))))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()));

    // Emit all (bandId:bandHash -> docId) pairs across all 16 bands
    PCollection<KV<String, String>> bandBuckets =
        exactDeduped
            .apply(
                "B5/ComputeMinHashBands",
                ParDo.of(new MinHashBandEmitFn(sigSize, bands, rowsPerBand)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()));

    // Group band buckets -> candidate edges (doc -> minClusterId)
    PCollection<KV<String, String>> candidateMin =
        bandBuckets
            .apply("B5/Stage2_LshBandGBK", GroupByKey.create())
            .apply(
                "B5/EmitBandMinCluster",
                ParDo.of(
                    new DoFn<KV<String, Iterable<String>>, KV<String, String>>() {
                      @ProcessElement
                      public void processElement(
                          @Element KV<String, Iterable<String>> kv,
                          OutputReceiver<KV<String, String>> out) {
                        List<String> members = new ArrayList<>();
                        String minId = null;
                        for (String id : kv.getValue()) {
                          members.add(id);
                          if (minId == null || id.compareTo(minId) < 0) {
                            minId = id;
                          }
                        }
                        if (minId != null && members.size() > 1) {
                          for (String m : members) {
                            out.output(KV.of(m, minId));
                          }
                        }
                      }
                    }))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()));

    // Iterative cluster propagation waves (6 serial shuffle stages for deep LSH convergence)
    PCollection<KV<String, String>> mergedClusters =
        PCollectionList.of(docToCluster)
            .and(candidateMin)
            .apply("B5/FlattenInitialClusters", Flatten.pCollections());
    for (int round = 1; round <= 4; round++) {
      final int rIdx = round;
      PCollection<KV<String, String>> reduced =
          mergedClusters
              .apply("B5/Stage" + (round + 2) + "_MinClusterGBK", GroupByKey.create())
              .apply(
                  "B5/PickMinCluster_R" + rIdx,
                  ParDo.of(
                      new DoFn<KV<String, Iterable<String>>, KV<String, String>>() {
                        @ProcessElement
                        public void processElement(
                            @Element KV<String, Iterable<String>> kv,
                            OutputReceiver<KV<String, String>> out) {
                          String best = kv.getKey();
                          for (String c : kv.getValue()) {
                            if (c.compareTo(best) < 0) {
                              best = c;
                            }
                          }
                          out.output(KV.of(kv.getKey(), best));
                        }
                      }))
              .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()));

      // Reverse-propagate canonical cluster IDs across linked cluster hubs
      mergedClusters =
          reduced
              .apply(
                  "B5/SwapClusterKey_R" + rIdx,
                  MapElements.into(
                          TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptors.strings()))
                      .via(kv -> KV.of(kv.getValue(), kv.getKey())))
              .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
              .apply("B5/Stage" + (round + 6) + "_ClusterHubGBK", GroupByKey.create())
              .apply(
                  "B5/ReassignFromHub_R" + rIdx,
                  ParDo.of(
                      new DoFn<KV<String, Iterable<String>>, KV<String, String>>() {
                        @ProcessElement
                        public void processElement(
                            @Element KV<String, Iterable<String>> kv,
                            OutputReceiver<KV<String, String>> out) {
                          String hub = kv.getKey();
                          for (String member : kv.getValue()) {
                            out.output(KV.of(member, hub));
                          }
                        }
                      }))
              .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()));
    }

    // Final CoGroupByKey decision join: retain only canonical documents (record_key == cluster_id)
    TupleTag<Row> docTag = new TupleTag<>();
    TupleTag<String> clusterTag = new TupleTag<>();
    PCollection<KV<String, Row>> keyedDocs =
        exactDeduped
            .apply(
                "B5/KeyExactDocs",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getString("record_key"), r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));

    return KeyedPCollectionTuple.of(docTag, keyedDocs)
        .and(clusterTag, mergedClusters)
        .apply("B5/Stage12_DecisionCoGroupByKey", CoGroupByKey.create())
        .apply(
            "B5/FilterCanonicalRecords",
            ParDo.of(
                new DoFn<KV<String, CoGbkResult>, Row>() {
                  @ProcessElement
                  public void processElement(
                      @Element KV<String, CoGbkResult> kv, OutputReceiver<Row> out) {
                    String key = kv.getKey();
                    CoGbkResult res = kv.getValue();
                    String clusterId = key;
                    for (String c : res.getAll(clusterTag)) {
                      if (c.compareTo(clusterId) < 0) {
                        clusterId = c;
                      }
                    }
                    if (key.equals(clusterId)) {
                      for (Row doc : res.getAll(docTag)) {
                        out.output(doc);
                        break;
                      }
                    }
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /**
   * B7: Deep multi-join analytical DAG joining store_sales + web_sales + catalog_sales + customer +
   * broadcast View.asMap(item), chained CoGroupByKey joins, multi-stage Combine, and Distinct.
   */
  public static PCollection<Row> applyB7DeepMultiJoinDag(
      PCollection<Row> storeSales,
      PCollection<Row> webSales,
      PCollection<Row> catalogSales,
      PCollection<Row> customers,
      PCollection<Row> items) {
    // Broadcast View.asMap side input (item table)
    PCollectionView<Map<Long, String>> itemLookup =
        items
            .apply(
                "B7/ItemKeyValue",
                MapElements.into(
                        TypeDescriptors.kvs(TypeDescriptors.longs(), TypeDescriptors.strings()))
                    .via(r -> KV.of(r.getInt64("item_id"), r.getString("payload"))))
            .apply("B7/DedupItemMapKeys", Combine.perKey((a, b) -> a))
            .apply("B7/BroadcastItemAsMap", View.asMap());

    // Enrich store_sales via broadcast side input
    PCollection<KV<Long, Row>> enrichedStoreByCust =
        storeSales
            .apply(
                "B7/EnrichStoreWithItems",
                ParDo.of(
                        new DoFn<Row, KV<Long, Row>>() {
                          @ProcessElement
                          public void processElement(ProcessContext c) {
                            Row r = c.element();
                            Map<Long, String> map = c.sideInput(itemLookup);
                            String itemDesc = map.getOrDefault(r.getInt64("item_id"), "unknown");
                            Row enriched =
                                BenchmarkRecord.createRow(
                                    r.getString("record_key"),
                                    r.getInt64("event_ts_ms"),
                                    r.getInt64("customer_id"),
                                    r.getInt64("item_id"),
                                    r.getDouble("metric_value"),
                                    r.getInt32("category"),
                                    itemDesc.substring(0, Math.min(64, itemDesc.length())));
                            c.output(KV.of(r.getInt64("customer_id"), enriched));
                          }
                        })
                    .withSideInputs(itemLookup))
            .setCoder(KvCoder.of(VarLongCoder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));

    PCollection<KV<Long, Row>> custById =
        customers
            .apply(
                "B7/KeyCustomers",
                MapElements.into(
                        TypeDescriptors.kvs(TypeDescriptors.longs(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getInt64("customer_id"), r)))
            .setCoder(KvCoder.of(VarLongCoder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));

    // Join 1: Sparse left join store_sales x customer
    TupleTag<Row> storeTag = new TupleTag<>();
    TupleTag<Row> custTag = new TupleTag<>();
    PCollection<KV<Long, Row>> storeJoinedCust =
        KeyedPCollectionTuple.of(storeTag, enrichedStoreByCust)
            .and(custTag, custById)
            .apply("B7/Join1_StoreCustomerCoGBK", CoGroupByKey.create())
            .apply(
                "B7/Join1_Emit",
                ParDo.of(
                    new DoFn<KV<Long, CoGbkResult>, KV<Long, Row>>() {
                      @ProcessElement
                      public void processElement(
                          @Element KV<Long, CoGbkResult> kv, OutputReceiver<KV<Long, Row>> out) {
                        String custTagStr = "anon";
                        for (Row c : kv.getValue().getAll(custTag)) {
                          custTagStr = c.getString("record_key");
                          break;
                        }
                        for (Row s : kv.getValue().getAll(storeTag)) {
                          out.output(
                              KV.of(
                                  s.getInt64("item_id"),
                                  BenchmarkRecord.createRow(
                                      s.getString("record_key"),
                                      s.getInt64("event_ts_ms"),
                                      kv.getKey(),
                                      s.getInt64("item_id"),
                                      s.getDouble("metric_value"),
                                      s.getInt32("category"),
                                      custTagStr + "|" + s.getString("payload"))));
                        }
                      }
                    }))
            .setCoder(KvCoder.of(VarLongCoder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));

    // Join 2: Full outer CoGroupByKey with web_sales on item_id
    PCollection<KV<Long, Row>> webByItem =
        webSales
            .apply(
                "B7/KeyWebByItem",
                MapElements.into(
                        TypeDescriptors.kvs(TypeDescriptors.longs(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getInt64("item_id"), r)))
            .setCoder(KvCoder.of(VarLongCoder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));

    TupleTag<Row> leftTag = new TupleTag<>();
    TupleTag<Row> webTag = new TupleTag<>();
    PCollection<KV<Long, Row>> storeWebByCust =
        KeyedPCollectionTuple.of(leftTag, storeJoinedCust)
            .and(webTag, webByItem)
            .apply("B7/Join2_FullOuterWebCoGBK", CoGroupByKey.create())
            .apply(
                "B7/Join2_Merge",
                ParDo.of(
                    new DoFn<KV<Long, CoGbkResult>, KV<Long, Row>>() {
                      @ProcessElement
                      public void processElement(
                          @Element KV<Long, CoGbkResult> kv, OutputReceiver<KV<Long, Row>> out) {
                        double webSum = 0.0;
                        long webCount = 0;
                        for (Row w : kv.getValue().getAll(webTag)) {
                          webSum += w.getDouble("metric_value");
                          webCount++;
                        }
                        boolean emitted = false;
                        for (Row s : kv.getValue().getAll(leftTag)) {
                          emitted = true;
                          out.output(
                              KV.of(
                                  s.getInt64("customer_id"),
                                  BenchmarkRecord.createRow(
                                      s.getString("record_key"),
                                      s.getInt64("event_ts_ms"),
                                      s.getInt64("customer_id"),
                                      kv.getKey(),
                                      s.getDouble("metric_value")
                                          + (webCount > 0 ? webSum / webCount : 0.0),
                                      s.getInt32("category"),
                                      s.getString("payload"))));
                        }
                        if (!emitted && webCount > 0) {
                          out.output(
                              KV.of(
                                  kv.getKey(),
                                  BenchmarkRecord.createRow(
                                      "web_only_" + kv.getKey(),
                                      0L,
                                      kv.getKey(),
                                      kv.getKey(),
                                      webSum,
                                      1,
                                      "web_only")));
                        }
                      }
                    }))
            .setCoder(KvCoder.of(VarLongCoder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));

    // Join 3: CoGroupByKey with catalog_sales on customer_id
    PCollection<KV<Long, Row>> catByCust =
        catalogSales
            .apply(
                "B7/KeyCatalogByCust",
                MapElements.into(
                        TypeDescriptors.kvs(TypeDescriptors.longs(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getInt64("customer_id"), r)))
            .setCoder(KvCoder.of(VarLongCoder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));

    TupleTag<Row> swTag = new TupleTag<>();
    TupleTag<Row> catTag = new TupleTag<>();
    PCollection<Row> joinedAll =
        KeyedPCollectionTuple.of(swTag, storeWebByCust)
            .and(catTag, catByCust)
            .apply("B7/Join3_CatalogCoGBK", CoGroupByKey.create())
            .apply(
                "B7/Join3_Emit",
                ParDo.of(
                    new DoFn<KV<Long, CoGbkResult>, Row>() {
                      @ProcessElement
                      public void processElement(
                          @Element KV<Long, CoGbkResult> kv, OutputReceiver<Row> out) {
                        double catSum = 0.0;
                        for (Row cat : kv.getValue().getAll(catTag)) {
                          catSum += cat.getDouble("metric_value");
                        }
                        for (Row sw : kv.getValue().getAll(swTag)) {
                          out.output(
                              BenchmarkRecord.createRow(
                                  sw.getString("record_key"),
                                  sw.getInt64("event_ts_ms"),
                                  kv.getKey(),
                                  sw.getInt64("item_id"),
                                  sw.getDouble("metric_value") + catSum,
                                  sw.getInt32("category"),
                                  sw.getString("payload")));
                        }
                      }
                    }))
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    // Multi-stage Combine + Distinct + final category rollup
    PCollection<Row> stageCombined =
        CoreEngineBatchTopologies.applyB3CombinePerKey(joinedAll, 0, "B7/StageCombine");
    PCollection<Row> deduped =
        stageCombined.apply(
            "B7/DistinctRows",
            Distinct.<Row, String>withRepresentativeValueFn(
                    r ->
                        r.getString("record_key")
                            + "|"
                            + r.getInt64("customer_id")
                            + "|"
                            + r.getInt64("item_id"))
                .withRepresentativeType(TypeDescriptors.strings()));
    return deduped
        .apply(
            "B7/KeyByCustomerRollup",
            MapElements.into(
                    TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                .via(r -> KV.of("cust_" + (r.getInt64("customer_id") % 50_000L), r)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .apply(
            "B7/FinalCombine", Combine.perKey(new CoreEngineBatchTopologies.MetricStatsCombineFn()))
        .apply(
            "B7/FormatFinal",
            ParDo.of(
                new DoFn<KV<String, CoreEngineBatchTopologies.MetricStats>, Row>() {
                  @ProcessElement
                  public void processElement(
                      @Element KV<String, CoreEngineBatchTopologies.MetricStats> kv,
                      OutputReceiver<Row> out) {
                    CoreEngineBatchTopologies.MetricStats s = kv.getValue();
                    out.output(
                        BenchmarkRecord.createRow(
                            kv.getKey(), s.maxTsMs, s.count, s.sampleItemId, s.sum, 0, "b7_dag"));
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /** B8: Shallow 3-way CoGroupByKey join across store_sales + web_sales + catalog_sales. */
  public static PCollection<Row> applyB8ThreeWayCoGroupByKey(
      PCollection<Row> storeSales, PCollection<Row> webSales, PCollection<Row> catalogSales) {
    TupleTag<Row> t1 = new TupleTag<>();
    TupleTag<Row> t2 = new TupleTag<>();
    TupleTag<Row> t3 = new TupleTag<>();

    PCollection<KV<Long, Row>> k1 =
        storeSales
            .apply(
                "B8/KeyStore",
                MapElements.into(
                        TypeDescriptors.kvs(TypeDescriptors.longs(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getInt64("customer_id"), r)))
            .setCoder(KvCoder.of(VarLongCoder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));
    PCollection<KV<Long, Row>> k2 =
        webSales
            .apply(
                "B8/KeyWeb",
                MapElements.into(
                        TypeDescriptors.kvs(TypeDescriptors.longs(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getInt64("customer_id"), r)))
            .setCoder(KvCoder.of(VarLongCoder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));
    PCollection<KV<Long, Row>> k3 =
        catalogSales
            .apply(
                "B8/KeyCatalog",
                MapElements.into(
                        TypeDescriptors.kvs(TypeDescriptors.longs(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getInt64("customer_id"), r)))
            .setCoder(KvCoder.of(VarLongCoder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));

    return KeyedPCollectionTuple.of(t1, k1)
        .and(t2, k2)
        .and(t3, k3)
        .apply("B8/ThreeWayCoGroupByKey", CoGroupByKey.create())
        .apply(
            "B8/AggregateStateBackedIterables",
            ParDo.of(
                new DoFn<KV<Long, CoGbkResult>, Row>() {
                  @ProcessElement
                  public void processElement(
                      @Element KV<Long, CoGbkResult> kv, OutputReceiver<Row> out) {
                    long c1 = 0;
                    long c2 = 0;
                    long c3 = 0;
                    double total = 0.0;
                    long maxTs = 0L;
                    for (Row r : kv.getValue().getAll(t1)) {
                      c1++;
                      total += r.getDouble("metric_value");
                      maxTs = Math.max(maxTs, r.getInt64("event_ts_ms"));
                    }
                    for (Row r : kv.getValue().getAll(t2)) {
                      c2++;
                      total += r.getDouble("metric_value");
                      maxTs = Math.max(maxTs, r.getInt64("event_ts_ms"));
                    }
                    for (Row r : kv.getValue().getAll(t3)) {
                      c3++;
                      total += r.getDouble("metric_value");
                      maxTs = Math.max(maxTs, r.getInt64("event_ts_ms"));
                    }
                    out.output(
                        BenchmarkRecord.createRow(
                            "cust_" + kv.getKey(),
                            maxTs,
                            kv.getKey(),
                            c1 + c2 + c3,
                            total,
                            (int) ((c1 > 0 ? 1 : 0) + (c2 > 0 ? 2 : 0) + (c3 > 0 ? 4 : 0)),
                            "s=" + c1 + ",w=" + c2 + ",c=" + c3));
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /**
   * B10: Multi-source Flatten, multi-stage aggregation, Reshuffle, 50/50 dual-sink fan-out + DLQ.
   */
  public static PCollectionTuple applyB10MultiSourceFlattenFanout(
      PCollection<Row> src1, PCollection<Row> src2, PCollection<Row> src3, double dlqRate) {
    PCollection<Row> flattened =
        PCollectionList.of(src1)
            .and(src2)
            .and(src3)
            .apply("B10/FlattenThreeTables", Flatten.pCollections());

    PCollectionTuple validated =
        flattened.apply(
            "B10/ValidateAndSplitDlq",
            ParDo.of(
                    new DoFn<Row, Row>() {
                      @ProcessElement
                      public void processElement(@Element Row r, MultiOutputReceiver out) {
                        int bucket =
                            (int)
                                Math.floorMod(
                                    BenchmarkRecord.hashString(r.getString("record_key")), 10_000L);
                        boolean malformed =
                            r.getInt32("category") < 0
                                || bucket < (int) Math.round(dlqRate * 10_000.0);
                        if (malformed) {
                          out.get(DLQ_TAG).output(r);
                        } else {
                          out.get(MAIN_TAG).output(r);
                        }
                      }
                    })
                .withOutputTags(MAIN_TAG, TupleTagList.of(DLQ_TAG)));

    PCollection<Row> stage1 =
        CoreEngineBatchTopologies.applyB3CombinePerKey(
            validated.get(MAIN_TAG).setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)),
            0,
            "B10/Combine");

    PCollection<Row> stage2 =
        stage1
            .apply(
                "B10/KeyByItemRollup",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of("item_" + r.getInt64("item_id"), r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply(
                "B10/Stage2_Combine",
                Combine.perKey(new CoreEngineBatchTopologies.MetricStatsCombineFn()))
            .apply(
                "B10/Stage2_ToRow",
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
                                "b10_agg"));
                      }
                    }))
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA))
            .apply("B10/ReshuffleBeforeFanout", Reshuffle.viaRandomKey());

    PCollectionTuple fannedOut =
        stage2.apply(
            "B10/Split5050Sinks",
            ParDo.of(
                    new DoFn<Row, Row>() {
                      @ProcessElement
                      public void processElement(@Element Row r, MultiOutputReceiver out) {
                        if ((BenchmarkRecord.hashString(r.getString("record_key")) & 1L) == 0L) {
                          out.get(MAIN_TAG).output(r);
                        } else {
                          out.get(SECONDARY_TAG).output(r);
                        }
                      }
                    })
                .withOutputTags(MAIN_TAG, TupleTagList.of(SECONDARY_TAG)));

    return PCollectionTuple.of(
            MAIN_TAG, fannedOut.get(MAIN_TAG).setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .and(
            SECONDARY_TAG,
            fannedOut.get(SECONDARY_TAG).setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .and(DLQ_TAG, validated.get(DLQ_TAG).setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));
  }

  /**
   * B13: Combine.globally Bloom filter (1% FPR) broadcast via View.asSingleton -> pre-filter fact
   * -> CoGroupByKey with dim -> extreme fan-in Combine onto 100 heavy keys.
   */
  public static PCollection<Row> applyB13BloomPreFilteredJoin(
      PCollection<Row> facts, PCollection<Row> dims, double bloomFpr, int heavyKeyCount) {
    int numHeavyKeys = Math.max(1, heavyKeyCount);

    PCollectionView<byte[]> bloomView =
        dims.apply(
                "B13/ExtractDimKeys",
                MapElements.into(TypeDescriptors.longs()).via(r -> r.getInt64("customer_id")))
            .apply(
                "B13/BuildGlobalBloomFilter",
                Combine.globally(new BenchmarkRecord.BloomFilterCombineFn(1_000_000L, bloomFpr)))
            .apply("B13/BroadcastBloom", View.asSingleton());

    PCollection<KV<Long, Row>> filteredFacts =
        facts
            .apply(
                "B13/PreFilterFactsWithBloom",
                ParDo.of(
                        new DoFn<Row, KV<Long, Row>>() {
                          private transient BenchmarkRecord.BloomFilter cachedFilter;

                          @ProcessElement
                          public void processElement(ProcessContext c) {
                            if (cachedFilter == null) {
                              cachedFilter =
                                  BenchmarkRecord.BloomFilter.fromByteArray(c.sideInput(bloomView));
                            }
                            Row r = c.element();
                            long k = r.getInt64("customer_id");
                            if (cachedFilter.mightContain(k)) {
                              c.output(KV.of(k, r));
                            }
                          }
                        })
                    .withSideInputs(bloomView))
            .setCoder(KvCoder.of(VarLongCoder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));

    PCollection<KV<Long, Row>> keyedDims =
        dims.apply(
                "B13/KeyDims",
                MapElements.into(
                        TypeDescriptors.kvs(TypeDescriptors.longs(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getInt64("customer_id"), r)))
            .setCoder(KvCoder.of(VarLongCoder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));

    TupleTag<Row> factTag = new TupleTag<>();
    TupleTag<Row> dimTag = new TupleTag<>();
    PCollection<Row> joined =
        KeyedPCollectionTuple.of(factTag, filteredFacts)
            .and(dimTag, keyedDims)
            .apply("B13/CoGroupByKey", CoGroupByKey.create())
            .apply(
                "B13/InnerJoinAndAssignHeavyKey",
                ParDo.of(
                    new DoFn<KV<Long, CoGbkResult>, Row>() {
                      @ProcessElement
                      public void processElement(
                          @Element KV<Long, CoGbkResult> kv, OutputReceiver<Row> out) {
                        Row dim = null;
                        for (Row d : kv.getValue().getAll(dimTag)) {
                          dim = d;
                          break;
                        }
                        if (dim == null) {
                          return;
                        }
                        String heavyKey =
                            "heavy_" + Math.floorMod(kv.getKey(), (long) numHeavyKeys);
                        for (Row f : kv.getValue().getAll(factTag)) {
                          out.output(
                              BenchmarkRecord.createRow(
                                  heavyKey,
                                  f.getInt64("event_ts_ms"),
                                  kv.getKey(),
                                  f.getInt64("item_id"),
                                  f.getDouble("metric_value") + dim.getDouble("metric_value"),
                                  f.getInt32("category"),
                                  f.getString("payload")));
                        }
                      }
                    }))
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    // Extreme fan-in reduction collapsing matched rows onto 100 heavy aggregate keys
    return joined
        .apply(
            "B13/KeyByHeavy",
            MapElements.into(
                    TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                .via(r -> KV.of(r.getString("record_key"), r)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .apply("B13/ExtremeFanInGBK", GroupByKey.create())
        .apply(
            "B13/MergeHeavyAggregate",
            ParDo.of(
                new DoFn<KV<String, Iterable<Row>>, Row>() {
                  @ProcessElement
                  public void processElement(
                      @Element KV<String, Iterable<Row>> kv, OutputReceiver<Row> out) {
                    double total = 0.0;
                    long cnt = 0L;
                    long maxTs = 0L;
                    StringBuilder summary = new StringBuilder();
                    for (Row r : kv.getValue()) {
                      total += r.getDouble("metric_value");
                      cnt++;
                      maxTs = Math.max(maxTs, r.getInt64("event_ts_ms"));
                      if (summary.length() < 4096) {
                        summary.append(r.getInt64("customer_id")).append(';');
                      }
                    }
                    out.output(
                        BenchmarkRecord.createRow(
                            kv.getKey(), maxTs, cnt, 0L, total, (int) cnt, summary.toString()));
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /**
   * B15: Iterative fixed-point graph loop (12 unrolled connected-components convergence rounds
   * alternating CoGroupByKey message propagation with Min.perKey label reduction).
   */
  public static PCollection<Row> applyB15IterativeGraphLoop(PCollection<Row> edges, int rounds) {
    int numRounds = Math.max(1, rounds);
    // Treat customer_id = src vertex, item_id = dst vertex
    PCollection<KV<Long, Long>> adjacency =
        edges
            .apply(
                "B15/ExtractUndirectedEdges",
                ParDo.of(
                    new DoFn<Row, KV<Long, Long>>() {
                      @ProcessElement
                      public void processElement(
                          @Element Row r, OutputReceiver<KV<Long, Long>> out) {
                        long u = r.getInt64("customer_id");
                        long v = r.getInt64("item_id");
                        out.output(KV.of(u, v));
                        out.output(KV.of(v, u));
                      }
                    }))
            .setCoder(KvCoder.of(VarLongCoder.of(), VarLongCoder.of()));

    // Initial vertex label = min(self, neighbors)
    PCollection<KV<Long, Long>> labels =
        adjacency
            .apply(
                "B15/InitSelfLabels",
                ParDo.of(
                    new DoFn<KV<Long, Long>, KV<Long, Long>>() {
                      @ProcessElement
                      public void processElement(
                          @Element KV<Long, Long> e, OutputReceiver<KV<Long, Long>> out) {
                        long m = Math.min(e.getKey(), e.getValue());
                        out.output(KV.of(e.getKey(), m));
                      }
                    }))
            .setCoder(KvCoder.of(VarLongCoder.of(), VarLongCoder.of()))
            .apply("B15/InitMinLabel", Min.perKey());

    TupleTag<Long> nbrTag = new TupleTag<>();
    TupleTag<Long> lblTag = new TupleTag<>();

    for (int r = 1; r <= numRounds; r++) {
      PCollection<KV<Long, Long>> propagated =
          KeyedPCollectionTuple.of(nbrTag, adjacency)
              .and(lblTag, labels)
              .apply("B15/Round" + r + "_CoGroupByKey", CoGroupByKey.create())
              .apply(
                  "B15/Round" + r + "_PropagateMinLabel",
                  ParDo.of(
                      new DoFn<KV<Long, CoGbkResult>, KV<Long, Long>>() {
                        @ProcessElement
                        public void processElement(
                            @Element KV<Long, CoGbkResult> kv, OutputReceiver<KV<Long, Long>> out) {
                          long u = kv.getKey();
                          long curLabel = u;
                          for (Long l : kv.getValue().getAll(lblTag)) {
                            curLabel = Math.min(curLabel, l);
                          }
                          out.output(KV.of(u, curLabel));
                          for (Long v : kv.getValue().getAll(nbrTag)) {
                            out.output(KV.of(v, curLabel));
                          }
                        }
                      }))
              .setCoder(KvCoder.of(VarLongCoder.of(), VarLongCoder.of()));

      labels = propagated.apply("B15/Round" + r + "_MinPerKey", Min.perKey());
    }

    return labels
        .apply(
            "B15/VertexComponentToRow",
            ParDo.of(
                new DoFn<KV<Long, Long>, Row>() {
                  @ProcessElement
                  public void processElement(@Element KV<Long, Long> kv, OutputReceiver<Row> out) {
                    out.output(
                        BenchmarkRecord.createRow(
                            "v_" + kv.getKey(),
                            0L,
                            kv.getKey(),
                            kv.getValue(),
                            (double) kv.getValue(),
                            0,
                            "component=" + kv.getValue()));
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /**
   * B16: Shallow side-input hash-join enrichment (0 user shuffles; broadcasts customer lookup via
   * View.asMap into a stateless enrichment ParDo).
   */
  public static PCollection<Row> applyB16SideInputHashJoin(
      PCollection<Row> facts, PCollection<Row> lookupDim) {
    PCollectionView<Map<Long, String>> lookupMap =
        lookupDim
            .apply(
                "B16/BuildLookupKv",
                MapElements.into(
                        TypeDescriptors.kvs(TypeDescriptors.longs(), TypeDescriptors.strings()))
                    .via(r -> KV.of(r.getInt64("customer_id"), r.getString("payload"))))
            .apply("B16/DedupLookup", Combine.perKey((a, b) -> a))
            .apply("B16/BroadcastViewAsMap", View.asMap());

    return facts
        .apply(
            "B16/EnrichZeroShuffle",
            ParDo.of(
                    new DoFn<Row, Row>() {
                      @ProcessElement
                      public void processElement(ProcessContext c) {
                        Row r = c.element();
                        Map<Long, String> map = c.sideInput(lookupMap);
                        String info = map.getOrDefault(r.getInt64("customer_id"), "miss");
                        c.output(
                            BenchmarkRecord.createRow(
                                r.getString("record_key"),
                                r.getInt64("event_ts_ms"),
                                r.getInt64("customer_id"),
                                r.getInt64("item_id"),
                                r.getDouble("metric_value"),
                                r.getInt32("category"),
                                info.substring(0, Math.min(128, info.length()))));
                      }
                    })
                .withSideInputs(lookupMap))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  static final class MinHashBandEmitFn extends DoFn<Row, KV<String, String>> {
    private final int sigSize;
    private final int bands;
    private final int rowsPerBand;

    MinHashBandEmitFn(int sigSize, int bands, int rowsPerBand) {
      this.sigSize = sigSize;
      this.bands = bands;
      this.rowsPerBand = rowsPerBand;
    }

    @ProcessElement
    public void processElement(@Element Row r, OutputReceiver<KV<String, String>> out) {
      byte[] bytes = r.getString("payload").getBytes(StandardCharsets.UTF_8);
      long[] minHashes = new long[sigSize];
      Arrays.fill(minHashes, Long.MAX_VALUE);

      int shingleLen = 5;
      int limit = Math.max(1, bytes.length - shingleLen + 1);
      // Sample up to 64 shingles per doc for realistic CPU work without O(N*128) blowup
      int step = Math.max(1, limit / 64);
      for (int pos = 0; pos < limit; pos += step) {
        long h = 0L;
        for (int j = 0; j < Math.min(shingleLen, bytes.length - pos); j++) {
          h = h * 31L + (bytes[pos + j] & 0xFFL);
        }
        long base = BenchmarkRecord.splitMix64(h);
        for (int s = 0; s < sigSize; s++) {
          long candidate = BenchmarkRecord.splitMix64(base ^ (0x9e3779b97f4a7c15L * (s + 1)));
          if (candidate < minHashes[s]) {
            minHashes[s] = candidate;
          }
        }
      }

      String docId = r.getString("record_key");
      for (int b = 0; b < bands; b++) {
        long bandHash = 17L * b;
        int start = b * rowsPerBand;
        int end = Math.min(sigSize, start + rowsPerBand);
        for (int i = start; i < end; i++) {
          bandHash = bandHash * 31L + minHashes[i];
        }
        out.output(KV.of("b" + b + "_" + Long.toHexString(bandHash), docId));
      }
    }
  }
}
