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
package org.apache.beam.sdk.testing.benchmarks.dataflow.io;

import com.google.bigtable.v2.RowFilter;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.channels.Channels;
import java.nio.channels.ReadableByteChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import org.apache.avro.file.DataFileStream;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.beam.runners.dataflow.options.DataflowPipelineOptions;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.extensions.avro.io.AvroIO;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.fs.MatchResult;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.bigtable.BigtableIO;
import org.apache.beam.sdk.io.parquet.ParquetIO;
import org.apache.beam.sdk.managed.Managed;
import org.apache.beam.sdk.testing.benchmarks.dataflow.BenchmarkOptions;
import org.apache.beam.sdk.testing.benchmarks.dataflow.BenchmarkRecord;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;

/** Pluggable batch source adapters emitting canonical {@link BenchmarkRecord#BEAM_SCHEMA} rows. */
@SuppressWarnings({"nullness"})
public final class BatchSourceFactory {

  private BatchSourceFactory() {}

  public static PCollection<Row> readPrimary(
      Pipeline p, BenchmarkOptions opts, String stagePrefix) {
    return readByKind(
        p,
        opts,
        opts.getSourceKind(),
        opts.getInputUri(),
        opts.getBigQueryInputTable(),
        stagePrefix);
  }

  public static PCollection<Row> readParquet(Pipeline p, String uri, String name) {
    return p.apply(name + "/ParquetRead", ParquetIO.read(BenchmarkRecord.AVRO_SCHEMA).from(uri))
        .apply(
            name + "/ToRow",
            MapElements.into(TypeDescriptor.of(Row.class)).via(BenchmarkRecord::fromGenericRecord))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  public static PCollection<Row> readAvro(Pipeline p, String uri, String name) {
    return p.apply(
            name + "/AvroRead", AvroIO.readGenericRecords(BenchmarkRecord.AVRO_SCHEMA).from(uri))
        .apply(
            name + "/ToRow",
            MapElements.into(TypeDescriptor.of(Row.class)).via(BenchmarkRecord::fromGenericRecord))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  public static PCollection<Row> readText(Pipeline p, String uri, String name) {
    return p.apply(name + "/TextRead", TextIO.read().from(uri))
        .apply(
            name + "/ToRow",
            MapElements.into(TypeDescriptor.of(Row.class)).via(BenchmarkRecord::fromJsonOrCsv))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  public static PCollection<Row> readBigQuery(
      Pipeline p, String tableSpec, BigQueryIO.TypedRead.Method method, String name) {
    return p.apply(name + "/BqRead", BigQueryIO.readTableRows().from(tableSpec).withMethod(method))
        .apply(
            name + "/ToRow",
            MapElements.into(TypeDescriptor.of(Row.class)).via(BenchmarkRecord::fromTableRow))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  public static PCollection<Row> readBigtable(Pipeline p, BenchmarkOptions opts, String name) {
    String btProject =
        opts.getBigtableProjectId().isEmpty()
            ? opts.as(DataflowPipelineOptions.class).getProject()
            : opts.getBigtableProjectId();
    return p.apply(
            name + "/BigtableScan",
            BigtableIO.read()
                .withProjectId(btProject)
                .withInstanceId(opts.getBigtableInstanceId())
                .withTableId(opts.getBigtableInputTableId())
                .withRowFilter(RowFilter.newBuilder().setCellsPerColumnLimitFilter(1).build()))
        .apply(name + "/BigtableRowToBenchRow", ParDo.of(new BigtableRowToBenchRowFn()))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  public static PCollection<Row> readIceberg(Pipeline p, BenchmarkOptions opts, String name) {
    Map<String, Object> catalogProps = new HashMap<>();
    catalogProps.put("type", "hadoop");
    catalogProps.put("warehouse", opts.getIcebergWarehouse());
    catalogProps.put("io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO");

    Map<String, String> confProps = new HashMap<>();
    confProps.put("fs.gs.auth.type", "APPLICATION_DEFAULT");

    Map<String, Object> config = new HashMap<>();
    config.put("table", opts.getIcebergInputTable());
    config.put("catalog_name", opts.getIcebergCatalogName());
    config.put("catalog_properties", catalogProps);
    config.put("config_properties", confProps);

    PCollectionRowTuple out =
        p.apply(name + "/ManagedIcebergRead", Managed.read(Managed.ICEBERG).withConfig(config));
    return out.get("output").setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  public static PCollection<Row> readCustomShardManifest(
      Pipeline p, String manifestUri, String name) {
    return p.apply(name + "/ReadManifest", TextIO.read().from(manifestUri))
        .apply(name + "/ReshuffleShards", Reshuffle.viaRandomKey())
        .apply(name + "/CustomShardReaderDoFn", ParDo.of(new CustomGcsShardReaderFn()))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /**
   * Zero-shuffle pre-sorted k-way bucket merge source for B11 (SortedBucketIO semantics in pure
   * Beam Java). Reads three pre-sorted, hash-bucketed Avro datasets aligned on bucket index {@code
   * 0..numBuckets-1} and emits merged joined rows directly inside the read stage without a
   * distributed CoGroupByKey shuffle.
   */
  public static PCollection<Row> readSortedBucketsCoMerge(
      Pipeline p,
      String bucketDir1,
      String bucketDir2,
      String bucketDir3,
      int numBuckets,
      String name) {
    List<Integer> bucketIds = new ArrayList<>(numBuckets);
    for (int i = 0; i < numBuckets; i++) {
      bucketIds.add(i);
    }
    return p.apply(name + "/CreateBucketIds", Create.of(bucketIds))
        .apply(name + "/DistributeBuckets", Reshuffle.viaRandomKey())
        .apply(
            name + "/SortedBucketKWayMerge",
            ParDo.of(new SortedBucketMergeDoFn(bucketDir1, bucketDir2, bucketDir3, numBuckets)))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  public static PCollection<Row> readByKind(
      Pipeline p,
      BenchmarkOptions opts,
      String kind,
      String uri,
      String bqTable,
      String stagePrefix) {
    switch (kind) {
      case "gcs_parquet":
        return readParquet(p, uri, stagePrefix);
      case "gcs_avro":
        return readAvro(p, uri, stagePrefix);
      case "gcs_text_csv_json":
        return readText(p, uri, stagePrefix);
      case "bq_storage_read":
        return readBigQuery(p, bqTable, BigQueryIO.TypedRead.Method.DIRECT_READ, stagePrefix);
      case "bq_export_read":
        return readBigQuery(p, bqTable, BigQueryIO.TypedRead.Method.EXPORT, stagePrefix);
      case "bigtable_scan":
        return readBigtable(p, opts, stagePrefix);
      case "iceberg_read":
        return readIceberg(p, opts, stagePrefix);
      case "custom_dofn_read":
        return readCustomShardManifest(p, uri, stagePrefix);
      case "sorted_bucket_io":
        return readSortedBucketsCoMerge(
            p,
            opts.getInputUri(),
            opts.getSecondaryInputUri(),
            opts.getTertiaryInputUri(),
            opts.getSmbBuckets(),
            stagePrefix);
      default:
        throw new IllegalArgumentException("Unsupported Java batch sourceKind: " + kind);
    }
  }

  static final class BigtableRowToBenchRowFn extends DoFn<com.google.bigtable.v2.Row, Row> {
    @ProcessElement
    public void processElement(@Element com.google.bigtable.v2.Row btRow, OutputReceiver<Row> out) {
      String key = btRow.getKey().toStringUtf8();
      String payload = "";
      if (btRow.getFamiliesCount() > 0
          && btRow.getFamilies(0).getColumnsCount() > 0
          && btRow.getFamilies(0).getColumns(0).getCellsCount() > 0) {
        payload = btRow.getFamilies(0).getColumns(0).getCells(0).getValue().toStringUtf8();
      }
      long hash = BenchmarkRecord.hashString(key);
      out.output(
          BenchmarkRecord.createRow(
              key,
              System.currentTimeMillis(),
              Math.floorMod(hash, 10_000_000L),
              Math.floorMod(hash >>> 16, 100_000L),
              (double) Math.floorMod(hash, 1000L),
              (int) Math.floorMod(hash, 16L),
              payload));
    }
  }

  static final class CustomGcsShardReaderFn extends DoFn<String, Row> {
    @ProcessElement
    public void processElement(@Element String shardUri, OutputReceiver<Row> out) throws Exception {
      String trimmed = shardUri.trim();
      if (trimmed.isEmpty()) {
        return;
      }
      MatchResult.Metadata metadata = FileSystems.matchSingleFileSpec(trimmed);
      try (ReadableByteChannel channel = FileSystems.open(metadata.resourceId());
          BufferedReader reader =
              new BufferedReader(
                  new InputStreamReader(
                      Channels.newInputStream(channel), StandardCharsets.UTF_8))) {
        String line;
        while ((line = reader.readLine()) != null) {
          if (!line.isEmpty()) {
            out.output(BenchmarkRecord.fromJsonOrCsv(line));
          }
        }
      }
    }
  }

  /** Streams three bucket-aligned sorted Avro files and performs an in-stage sorted merge join. */
  static final class SortedBucketMergeDoFn extends DoFn<Integer, Row> {
    private final String dir1;
    private final String dir2;
    private final String dir3;
    private final int numBuckets;

    SortedBucketMergeDoFn(String dir1, String dir2, String dir3, int numBuckets) {
      this.dir1 = stripTrailingSlash(dir1);
      this.dir2 = stripTrailingSlash(dir2);
      this.dir3 = stripTrailingSlash(dir3);
      this.numBuckets = numBuckets;
    }

    private static String stripTrailingSlash(String s) {
      if (s == null) {
        return "";
      }
      return s.endsWith("/") ? s.substring(0, s.length() - 1) : s;
    }

    private static final class Cursor {
      final int sourceIndex;
      final DataFileStream<GenericRecord> stream;
      Row current;

      Cursor(int sourceIndex, DataFileStream<GenericRecord> stream) {
        this.sourceIndex = sourceIndex;
        this.stream = stream;
        advance();
      }

      void advance() {
        if (stream.hasNext()) {
          current = BenchmarkRecord.fromGenericRecord(stream.next());
        } else {
          current = null;
        }
      }
    }

    @ProcessElement
    public void processElement(@Element Integer bucketId, OutputReceiver<Row> out)
        throws Exception {
      String suffix = String.format("/bucket-%05d-of-%05d.avro", bucketId, numBuckets);
      String[] paths = new String[] {dir1 + suffix, dir2 + suffix, dir3 + suffix};
      List<DataFileStream<GenericRecord>> openStreams = new ArrayList<>();
      PriorityQueue<Cursor> pq =
          new PriorityQueue<>(
              Comparator.comparing((Cursor c) -> c.current.getString("record_key"))
                  .thenComparingInt(c -> c.sourceIndex));
      try {
        for (int i = 0; i < paths.length; i++) {
          if (paths[i].startsWith("/bucket-")) {
            continue;
          }
          MatchResult match =
              FileSystems.match(paths[i], org.apache.beam.sdk.io.fs.EmptyMatchTreatment.ALLOW);
          if (match.metadata().isEmpty()) {
            continue;
          }
          ReadableByteChannel ch = FileSystems.open(match.metadata().get(0).resourceId());
          InputStream is = Channels.newInputStream(ch);
          DataFileStream<GenericRecord> dfs =
              new DataFileStream<>(is, new GenericDatumReader<>(BenchmarkRecord.AVRO_SCHEMA));
          openStreams.add(dfs);
          Cursor cursor = new Cursor(i, dfs);
          if (cursor.current != null) {
            pq.add(cursor);
          }
        }

        while (!pq.isEmpty()) {
          String activeKey = pq.peek().current.getString("record_key");
          double mergedMetric = 0.0;
          long maxTs = 0L;
          long customerId = 0L;
          long itemId = 0L;
          int category = 0;
          int count = 0;
          StringBuilder mergedPayload = new StringBuilder();
          while (!pq.isEmpty() && activeKey.equals(pq.peek().current.getString("record_key"))) {
            Cursor c = pq.poll();
            Row r = c.current;
            mergedMetric += r.getDouble("metric_value");
            maxTs = Math.max(maxTs, r.getInt64("event_ts_ms"));
            customerId = r.getInt64("customer_id");
            itemId = r.getInt64("item_id");
            category = r.getInt32("category");
            if (mergedPayload.length() < 512) {
              mergedPayload.append(
                  r.getString("payload"), 0, Math.min(128, r.getString("payload").length()));
            }
            count++;
            c.advance();
            if (c.current != null) {
              pq.add(c);
            }
          }
          out.output(
              BenchmarkRecord.createRow(
                  activeKey,
                  maxTs,
                  customerId,
                  itemId,
                  mergedMetric,
                  category,
                  "smb_merged_n=" + count + ":" + mergedPayload));
        }
      } finally {
        for (DataFileStream<GenericRecord> dfs : openStreams) {
          try {
            dfs.close();
          } catch (Exception ignored) {
            // best effort close
          }
        }
      }
    }
  }
}
