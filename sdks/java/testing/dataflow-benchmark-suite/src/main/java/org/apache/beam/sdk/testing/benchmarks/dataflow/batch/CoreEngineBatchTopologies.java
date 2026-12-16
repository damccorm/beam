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

import java.io.Serializable;
import java.util.Comparator;
import java.util.List;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.extensions.sorter.BufferedExternalSorter;
import org.apache.beam.sdk.extensions.sorter.SortValues;
import org.apache.beam.sdk.testing.benchmarks.dataflow.BenchmarkRecord;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.transforms.Top;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.beam.sdk.values.TypeDescriptors;

/**
 * Core engine batch gates: B1 (Map-only), B2 (Raw GBK), B3 (Combine.perKey), B4 (5-hop Sort/Top).
 */
@SuppressWarnings({"nullness"})
public final class CoreEngineBatchTopologies {

  private CoreEngineBatchTopologies() {}

  /** B1: Zero-shuffle map-only analytical pass-through (non-data-reducing normalization). */
  public static PCollection<Row> applyB1MapOnly(PCollection<Row> input) {
    return input
        .apply(
            "B1/AnalyticalPassThrough",
            ParDo.of(
                new DoFn<Row, Row>() {
                  @ProcessElement
                  public void processElement(@Element Row row, OutputReceiver<Row> out) {
                    String key = row.getString("record_key");
                    double normalized = row.getDouble("metric_value") * 1.05 + 0.01;
                    int bucket = (int) Math.floorMod(BenchmarkRecord.hashString(key), 64L);
                    out.output(
                        BenchmarkRecord.createRow(
                            key,
                            row.getInt64("event_ts_ms"),
                            row.getInt64("customer_id"),
                            row.getInt64("item_id"),
                            normalized,
                            bucket,
                            row.getString("payload")));
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /** B2: Single-hop raw GroupByKey without pre-aggregation reduction. */
  public static PCollection<Row> applyB2RawGroupByKey(PCollection<Row> input) {
    return input
        .apply(
            "B2/KeyByRecordKey",
            MapElements.into(
                    TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                .via(r -> KV.of(r.getString("record_key"), r)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .apply("B2/GroupByKey", GroupByKey.create())
        .apply(
            "B2/EmitGroupedRecords",
            ParDo.of(
                new DoFn<KV<String, Iterable<Row>>, Row>() {
                  @ProcessElement
                  public void processElement(
                      @Element KV<String, Iterable<Row>> kv, OutputReceiver<Row> out) {
                    long seq = 0L;
                    double runningSum = 0.0;
                    for (Row r : kv.getValue()) {
                      seq++;
                      runningSum += r.getDouble("metric_value");
                      out.output(
                          BenchmarkRecord.createRow(
                              kv.getKey(),
                              r.getInt64("event_ts_ms"),
                              r.getInt64("customer_id"),
                              r.getInt64("item_id"),
                              runningSum / seq,
                              r.getInt32("category"),
                              r.getString("payload")));
                    }
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /** B3: Single-hop associative Combine.perKey with optional withHotKeyFanout salting (B3-I2). */
  public static PCollection<Row> applyB3CombinePerKey(PCollection<Row> input, int hotKeyFanout) {
    return applyB3CombinePerKey(input, hotKeyFanout, "B3");
  }

  public static PCollection<Row> applyB3CombinePerKey(
      PCollection<Row> input, int hotKeyFanout, String prefix) {
    PCollection<KV<String, Row>> keyed =
        input
            .apply(
                prefix + "/KeyByRecordKey",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getString("record_key"), r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));

    Combine.PerKey<String, Row, MetricStats> combine = Combine.perKey(new MetricStatsCombineFn());
    PCollection<KV<String, MetricStats>> combined =
        hotKeyFanout > 1
            ? keyed.apply(
                prefix + "/CombineWithHotKeyFanout", combine.withHotKeyFanout(hotKeyFanout))
            : keyed.apply(prefix + "/CombinePerKey", combine);

    return combined
        .apply(
            prefix + "/StatsToRow",
            ParDo.of(
                new DoFn<KV<String, MetricStats>, Row>() {
                  @ProcessElement
                  public void processElement(
                      @Element KV<String, MetricStats> kv, OutputReceiver<Row> out) {
                    MetricStats s = kv.getValue();
                    out.output(
                        BenchmarkRecord.createRow(
                            kv.getKey(),
                            s.maxTsMs,
                            s.count,
                            s.sampleItemId,
                            s.sum,
                            (int) (s.count & 0x7FFFFFFF),
                            "min=" + s.min + ",max=" + s.max + ",cnt=" + s.count));
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /**
   * B4: 5-hop serial shuffle and secondary sort: (1) Reshuffle -> (2) Combine.perKey -> (3) GBK +
   * SortValues -> (4) Top.perKey(K) -> (5) Final GBK.
   */
  public static PCollection<Row> applyB4FiveHopSerialShuffle(PCollection<Row> input, int topK) {
    // Hop 1: Reshuffle
    PCollection<Row> hop1 =
        input
            .apply("B4/Hop1_Reshuffle", Reshuffle.viaRandomKey())
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    // Hop 2: Combine.perKey on (category:record_key)
    PCollection<KV<String, MetricStats>> hop2 =
        hop1.apply(
                "B4/Hop2_KeyByComposite",
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(), TypeDescriptor.of(Row.class)))
                    .via(r -> KV.of(r.getInt32("category") + ":" + r.getString("record_key"), r)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply("B4/Hop2_CombinePerKey", Combine.perKey(new MetricStatsCombineFn()));

    // Hop 3: GroupByKey + SortValues by secondary sort key (reversed metric order / timestamp)
    PCollection<KV<String, Iterable<KV<byte[], Row>>>> hop3Sorted =
        hop2.apply(
                "B4/Hop3_AttachSecondarySortKey",
                ParDo.of(
                    new DoFn<KV<String, MetricStats>, KV<String, KV<byte[], Row>>>() {
                      @ProcessElement
                      public void processElement(
                          @Element KV<String, MetricStats> kv,
                          OutputReceiver<KV<String, KV<byte[], Row>>> out) {
                        String primaryKey =
                            "p_" + Math.floorMod(BenchmarkRecord.hashString(kv.getKey()), 10_000L);
                        MetricStats s = kv.getValue();
                        byte[] secondaryKey =
                            String.format("%016d:%s", s.maxTsMs, kv.getKey())
                                .getBytes(java.nio.charset.StandardCharsets.UTF_8);
                        Row row =
                            BenchmarkRecord.createRow(
                                kv.getKey(),
                                s.maxTsMs,
                                s.count,
                                s.sampleItemId,
                                s.sum,
                                0,
                                "sorted");
                        out.output(KV.of(primaryKey, KV.of(secondaryKey, row)));
                      }
                    }))
            .setCoder(
                KvCoder.of(
                    StringUtf8Coder.of(),
                    KvCoder.of(ByteArrayCoder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA))))
            .apply("B4/Hop3_GroupByPrimary", GroupByKey.create())
            .apply(
                "B4/Hop3_SortValues",
                SortValues.create(BufferedExternalSorter.options().withMemoryMB(64)));

    // Hop 4: Top.perKey(topK)
    PCollection<KV<String, List<Row>>> hop4Top =
        hop3Sorted
            .apply(
                "B4/Hop4_FlattenSorted",
                ParDo.of(
                    new DoFn<KV<String, Iterable<KV<byte[], Row>>>, KV<String, Row>>() {
                      @ProcessElement
                      public void processElement(
                          @Element KV<String, Iterable<KV<byte[], Row>>> kv,
                          OutputReceiver<KV<String, Row>> out) {
                        int rank = 0;
                        for (KV<byte[], Row> entry : kv.getValue()) {
                          Row r = entry.getValue();
                          String groupKey = "g_" + (rank % 256);
                          out.output(KV.of(groupKey, r));
                          rank++;
                        }
                      }
                    }))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
            .apply("B4/Hop4_TopPerKey", Top.perKey(topK, new RowMetricComparator()));

    // Hop 5: Final GroupByKey consolidating Top-K outputs
    return hop4Top
        .apply(
            "B4/Hop5_ReKeyFinal",
            ParDo.of(
                new DoFn<KV<String, List<Row>>, KV<String, Row>>() {
                  @ProcessElement
                  public void processElement(
                      @Element KV<String, List<Row>> kv, OutputReceiver<KV<String, Row>> out) {
                    for (Row r : kv.getValue()) {
                      out.output(KV.of(r.getString("record_key"), r));
                    }
                  }
                }))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)))
        .apply("B4/Hop5_FinalGroupByKey", GroupByKey.create())
        .apply(
            "B4/Hop5_EmitFinal",
            ParDo.of(
                new DoFn<KV<String, Iterable<Row>>, Row>() {
                  @ProcessElement
                  public void processElement(
                      @Element KV<String, Iterable<Row>> kv, OutputReceiver<Row> out) {
                    double total = 0.0;
                    long ts = 0L;
                    long cnt = 0L;
                    for (Row r : kv.getValue()) {
                      total += r.getDouble("metric_value");
                      ts = Math.max(ts, r.getInt64("event_ts_ms"));
                      cnt++;
                    }
                    out.output(
                        BenchmarkRecord.createRow(
                            kv.getKey(), ts, cnt, 0L, total, (int) cnt, "b4_final"));
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  public static final class RowMetricComparator implements Comparator<Row>, Serializable {
    private static final long serialVersionUID = 1L;

    @Override
    public int compare(Row a, Row b) {
      int cmp = Double.compare(a.getDouble("metric_value"), b.getDouble("metric_value"));
      if (cmp != 0) {
        return cmp;
      }
      return a.getString("record_key").compareTo(b.getString("record_key"));
    }
  }

  public static final class MetricStats implements Serializable {
    private static final long serialVersionUID = 1L;
    public long count;
    public double sum;
    public double min = Double.POSITIVE_INFINITY;
    public double max = Double.NEGATIVE_INFINITY;
    public long maxTsMs;
    public long sampleItemId;
  }

  public static final class MetricStatsCombineFn
      extends Combine.CombineFn<Row, MetricStats, MetricStats> {
    @Override
    public MetricStats createAccumulator() {
      return new MetricStats();
    }

    @Override
    public MetricStats addInput(MetricStats acc, Row input) {
      double v = input.getDouble("metric_value");
      acc.count++;
      acc.sum += v;
      if (v < acc.min) {
        acc.min = v;
      }
      if (v > acc.max) {
        acc.max = v;
      }
      acc.maxTsMs = Math.max(acc.maxTsMs, input.getInt64("event_ts_ms"));
      acc.sampleItemId = input.getInt64("item_id");
      return acc;
    }

    @Override
    public MetricStats mergeAccumulators(Iterable<MetricStats> accs) {
      MetricStats merged = createAccumulator();
      for (MetricStats a : accs) {
        if (a.count == 0) {
          continue;
        }
        merged.count += a.count;
        merged.sum += a.sum;
        merged.min = Math.min(merged.min, a.min);
        merged.max = Math.max(merged.max, a.max);
        merged.maxTsMs = Math.max(merged.maxTsMs, a.maxTsMs);
        merged.sampleItemId = a.sampleItemId;
      }
      return merged;
    }

    @Override
    public MetricStats extractOutput(MetricStats acc) {
      if (acc.count == 0) {
        acc.min = 0.0;
        acc.max = 0.0;
      }
      return acc;
    }
  }
}
