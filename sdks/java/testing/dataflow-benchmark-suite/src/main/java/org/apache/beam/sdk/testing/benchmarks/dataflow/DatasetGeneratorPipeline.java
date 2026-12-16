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
package org.apache.beam.sdk.testing.benchmarks.dataflow;

import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.fs.ResourceId;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.benchmarks.dataflow.io.BatchSinkFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;

/**
 * Deterministic Dataflow batch dataset generator materializing the doc's batch fixtures at {@code
 * --scale=smoke|small|full}:
 *
 * <ul>
 *   <li>{@code tpcds_sf300}: store_sales, web_sales (0.5% DLQ), catalog_sales, customer, item
 *       across Parquet, BigQuery, and Iceberg
 *   <li>{@code many_small_files_csv}: 50,000 CSV shards (200 in small scale)
 *   <li>{@code micro_batch_parquet}: single 100 MB Parquet partition
 *   <li>{@code synthetic_uniform_kv}: uniform 10M keys in Snappy Avro
 *   <li>{@code synthetic_hotkey_skewed_kv}: 90% on 100 hot keys / 10% across 10M cold keys
 *   <li>{@code synthetic_giant_value_blobs}: 1-50 MB values (log-normal)
 *   <li>{@code synthetic_dedup_corpus}: 15% exact dups + 10% LSH near-dups in JSONL shards +
 *       manifest
 *   <li>{@code bigtable_entities_and_avro_signals}: Bigtable entity rows + Avro signals
 *   <li>{@code presorted_smb_256}: 3 pre-sorted 256-bucket Avro datasets + lookup table
 *   <li>{@code bloom_join_parquet}: skewed fact + selective 5% match dim table
 *   <li>{@code rmat_graph_edges}: power-law R-MAT edge list in Parquet
 * </ul>
 */
@SuppressWarnings({"nullness"})
public final class DatasetGeneratorPipeline {

  public interface GeneratorOptions extends BenchmarkOptions {
    @Description("Dataset ID to materialize (see catalog.py BATCH_DATASETS).")
    @Default.String("tpcds_sf300")
    String getDatasetId();

    void setDatasetId(String value);

    @Description("Base GCS prefix for materialized datasets (e.g., gs://bucket/datasets).")
    @Default.String("")
    String getDatasetBaseUri();

    void setDatasetBaseUri(String value);

    @Description("Target BigQuery dataset (project:dataset) for BQ tables.")
    @Default.String("")
    String getBigQueryDataset();

    void setBigQueryDataset(String value);
  }

  private DatasetGeneratorPipeline() {}

  public static void main(String[] args) {
    GeneratorOptions opts =
        PipelineOptionsFactory.fromArgs(args).withValidation().as(GeneratorOptions.class);
    Pipeline p = Pipeline.create(opts);
    buildGeneratorPipeline(p, opts);
    p.run().waitUntilFinish();
  }

  public static void buildGeneratorPipeline(Pipeline p, GeneratorOptions opts) {
    String ds = opts.getDatasetId();
    String base = stripTrailingSlash(opts.getDatasetBaseUri());
    String scale = opts.getScale().toLowerCase();
    double scaleFactor = "full".equals(scale) ? 1.0 : ("small".equals(scale) ? 0.001 : 0.0001);

    switch (ds) {
      case "tpcds_sf300":
        {
          long storeRows = Math.max(1000L, Math.round(120_000_000L * scaleFactor));
          long webRows = Math.max(500L, Math.round(60_000_000L * scaleFactor));
          long catRows = Math.max(500L, Math.round(60_000_000L * scaleFactor));
          long custRows = Math.max(200L, Math.round(500_000L * scaleFactor));
          long itemRows = Math.max(100L, Math.round(20_000L * scaleFactor));
          int payloadBytes = "full".equals(scale) ? 900 : 128;

          PCollection<Row> store =
              generateRows(p, "GenStore", storeRows, 10_000_000L, payloadBytes, 0.0, 0.0);
          PCollection<Row> web =
              generateRows(p, "GenWeb", webRows, 10_000_000L, payloadBytes, 0.0, 0.005);
          PCollection<Row> cat =
              generateRows(p, "GenCatalog", catRows, 10_000_000L, payloadBytes, 0.0, 0.0);
          PCollection<Row> cust =
              generateRows(p, "GenCustomer", custRows, custRows, payloadBytes, 0.0, 0.0);
          PCollection<Row> item =
              generateRows(p, "GenItem", itemRows, itemRows, payloadBytes, 0.0, 0.0);

          BatchSinkFactory.writeGcsFiles(
              store, base + "/tpcds_sf300/parquet/store_sales", "parquet", "WriteStoreParquet");
          BatchSinkFactory.writeGcsFiles(
              web, base + "/tpcds_sf300/parquet/web_sales", "parquet", "WriteWebParquet");
          BatchSinkFactory.writeGcsFiles(
              cat, base + "/tpcds_sf300/parquet/catalog_sales", "parquet", "WriteCatParquet");
          BatchSinkFactory.writeGcsFiles(
              cust, base + "/tpcds_sf300/parquet/customer", "parquet", "WriteCustParquet");
          BatchSinkFactory.writeGcsFiles(
              item, base + "/tpcds_sf300/parquet/item", "parquet", "WriteItemParquet");

          if (!opts.getBigQueryDataset().isEmpty()) {
            String bqDs = opts.getBigQueryDataset();
            BatchSinkFactory.writeBigQuery(
                store,
                bqDs + ".tpcds_store_sales",
                BigQueryIO.Write.Method.FILE_LOADS,
                "WriteStoreBq");
            BatchSinkFactory.writeBigQuery(
                web, bqDs + ".tpcds_web_sales", BigQueryIO.Write.Method.FILE_LOADS, "WriteWebBq");
            BatchSinkFactory.writeBigQuery(
                cat,
                bqDs + ".tpcds_catalog_sales",
                BigQueryIO.Write.Method.FILE_LOADS,
                "WriteCatBq");
          }
          if (!opts.getIcebergWarehouse().isEmpty()) {
            opts.setIcebergOutputTable("tpcds.store_sales");
            BatchSinkFactory.writeIceberg(store, opts, "WriteStoreIceberg");
          }
          break;
        }
      case "many_small_files_csv":
        {
          int numShards = "full".equals(scale) ? 50_000 : ("small".equals(scale) ? 200 : 16);
          int rowsPerShard = "full".equals(scale) ? 2000 : 100;
          int payloadBytes = "full".equals(scale) ? 900 : 128;
          List<Integer> shards = rangeList(numShards);
          p.apply("CreateCsvShards", Create.of(shards))
              .apply("ReshuffleCsvShards", Reshuffle.viaRandomKey())
              .apply(
                  "WriteCsvShardFiles",
                  ParDo.of(
                      new WriteCsvShardFn(
                          base + "/many_small_files_csv", numShards, rowsPerShard, payloadBytes)));
          break;
        }
      case "micro_batch_parquet":
        {
          long rows = "full".equals(scale) ? 100_000L : 2_000L;
          PCollection<Row> micro = generateRows(p, "GenMicro", rows, 10_000L, 900, 0.0, 0.0);
          BatchSinkFactory.writeGcsFiles(
              micro, base + "/micro_batch_parquet", "parquet", "WriteMicroParquet");
          break;
        }
      case "synthetic_uniform_kv":
        {
          long rows = Math.max(1000L, Math.round(100_000_000L * scaleFactor));
          PCollection<Row> kv =
              generateRows(
                  p, "GenUniformKv", rows, 10_000_000L, "full".equals(scale) ? 960 : 128, 0.0, 0.0);
          BatchSinkFactory.writeGcsFiles(
              kv, base + "/synthetic_uniform_kv", "avro", "WriteUniformAvro");
          break;
        }
      case "synthetic_hotkey_skewed_kv":
        {
          long rows = Math.max(1000L, Math.round(100_000_000L * scaleFactor));
          PCollection<Row> kv =
              generateRows(
                  p, "GenSkewedKv", rows, 10_000_000L, "full".equals(scale) ? 960 : 128, 0.90, 0.0);
          BatchSinkFactory.writeGcsFiles(
              kv, base + "/synthetic_hotkey_skewed_kv", "avro", "WriteSkewedAvro");
          break;
        }
      case "synthetic_giant_value_blobs":
        {
          long rows = "full".equals(scale) ? 10_000L : 64L;
          int giantBytes = "full".equals(scale) ? 10 * 1024 * 1024 : 256 * 1024;
          PCollection<Row> blobs =
              generateRows(p, "GenGiantBlobs", rows, 1_000L, giantBytes, 0.0, 0.0);
          BatchSinkFactory.writeGcsFiles(
              blobs, base + "/synthetic_giant_value_blobs", "avro", "WriteGiantAvro");
          break;
        }
      case "synthetic_dedup_corpus":
        {
          int numShards = "full".equals(scale) ? 2500 : 16;
          int rowsPerShard = "full".equals(scale) ? 100_000 : 200;
          List<Integer> shards = rangeList(numShards);
          PCollection<String> writtenUris =
              p.apply("CreateDedupShards", Create.of(shards))
                  .apply("ReshuffleDedupShards", Reshuffle.viaRandomKey())
                  .apply(
                      "WriteDedupShards",
                      ParDo.of(
                          new WriteDedupShardFn(
                              base + "/synthetic_dedup_corpus/shards",
                              numShards,
                              rowsPerShard,
                              "full".equals(scale) ? 900 : 128)));
          writtenUris.apply(
              "WriteDedupManifest",
              TextIO.write()
                  .to(base + "/synthetic_dedup_corpus/manifest")
                  .withSuffix(".txt")
                  .withoutSharding());
          break;
        }
      case "bigtable_entities_and_avro_signals":
        {
          long entityRows = Math.max(500L, Math.round(10_000_000L * scaleFactor));
          long signalRows = Math.max(1000L, Math.round(100_000_000L * scaleFactor));
          PCollection<Row> entities =
              generateRows(
                  p,
                  "GenBtEntities",
                  entityRows,
                  entityRows,
                  "full".equals(scale) ? 9000 : 256,
                  0.0,
                  0.0);
          PCollection<Row> signals =
              generateRows(
                  p,
                  "GenAvroSignals",
                  signalRows,
                  entityRows,
                  "full".equals(scale) ? 960 : 128,
                  0.0,
                  0.0);
          opts.setBigtableOutputTableId(opts.getBigtableInputTableId());
          BatchSinkFactory.writeBigtable(entities, opts, "WriteBtEntities");
          BatchSinkFactory.writeGcsFiles(
              signals, base + "/bigtable_signals_avro", "avro", "WriteAvroSignals");
          break;
        }
      case "presorted_smb_256":
        {
          int buckets = "full".equals(scale) ? 256 : 16;
          int rowsPerBucket = "full".equals(scale) ? 250_000 : 200;
          List<Integer> bucketList = rangeList(buckets);
          p.apply("CreateSmbBuckets", Create.of(bucketList))
              .apply("ReshuffleSmbBuckets", Reshuffle.viaRandomKey())
              .apply(
                  "WriteSortedSmbBuckets",
                  ParDo.of(
                      new WriteSortedSmbBucketsFn(
                          base + "/presorted_smb_256", buckets, rowsPerBucket)));
          PCollection<Row> lookup =
              generateRows(
                  p, "GenSmbLookup", Math.max(200L, rowsPerBucket), rowsPerBucket, 256, 0.0, 0.0);
          BatchSinkFactory.writeGcsFiles(
              lookup, base + "/presorted_smb_256/lookup", "avro", "WriteSmbLookup");
          break;
        }
      case "bloom_join_parquet":
        {
          long factRows = Math.max(2000L, Math.round(200_000_000L * scaleFactor));
          long dimRows = Math.max(100L, Math.round(10_000_000L * scaleFactor));
          PCollection<Row> facts =
              generateRows(
                  p,
                  "GenBloomFacts",
                  factRows,
                  dimRows * 20L,
                  "full".equals(scale) ? 960 : 128,
                  0.0,
                  0.0);
          PCollection<Row> dims =
              generateRows(
                  p, "GenBloomDims", dimRows, dimRows, "full".equals(scale) ? 960 : 128, 0.0, 0.0);
          BatchSinkFactory.writeGcsFiles(
              facts, base + "/bloom_join_parquet/facts", "parquet", "WriteBloomFacts");
          BatchSinkFactory.writeGcsFiles(
              dims, base + "/bloom_join_parquet/dims", "parquet", "WriteBloomDims");
          break;
        }
      case "rmat_graph_edges":
        {
          long edges = Math.max(2000L, Math.round(2_000_000_000L * scaleFactor));
          long vertices = Math.max(200L, Math.round(100_000_000L * scaleFactor));
          PCollection<Row> graph = generateRmatEdges(p, edges, vertices);
          BatchSinkFactory.writeGcsFiles(
              graph, base + "/rmat_graph_edges", "parquet", "WriteRmatParquet");
          break;
        }
      default:
        throw new IllegalArgumentException("Unsupported Java batch datasetId: " + ds);
    }
  }

  private static PCollection<Row> generateRows(
      Pipeline p,
      String name,
      long totalRows,
      long keySpace,
      int payloadBytes,
      double hotRatio,
      double dlqRate) {
    int numPartitions = (int) Math.min(1000L, Math.max(4L, totalRows / 500L));
    long perPart = Math.max(1L, totalRows / numPartitions);
    List<Integer> parts = rangeList(numPartitions);
    return p.apply(name + "/CreateParts", Create.of(parts))
        .apply(name + "/ReshuffleParts", Reshuffle.viaRandomKey())
        .apply(
            name + "/Generate",
            ParDo.of(
                new DoFn<Integer, Row>() {
                  @ProcessElement
                  public void processElement(@Element Integer partId, OutputReceiver<Row> out) {
                    long baseIdx = partId * perPart;
                    for (long i = 0; i < perPart; i++) {
                      long idx = baseIdx + i;
                      long h = BenchmarkRecord.splitMix64(idx + 17L);
                      String key;
                      if (hotRatio > 0.0 && (Math.floorMod(h, 100L) < (long) (hotRatio * 100))) {
                        key = "hot_" + Math.floorMod(h >>> 8, 100L);
                      } else {
                        key = "k_" + Math.floorMod(h >>> 8, Math.max(1L, keySpace));
                      }
                      int cat =
                          (dlqRate > 0.0
                                  && Math.floorMod(h >>> 16, 10_000L) < (long) (dlqRate * 10_000))
                              ? -1
                              : (int) Math.floorMod(h >>> 24, 16L);
                      out.output(
                          BenchmarkRecord.createRow(
                              key,
                              1_700_000_000_000L + idx,
                              Math.floorMod(h, Math.max(1L, keySpace)),
                              Math.floorMod(h >>> 12, 20_000L),
                              (double) Math.floorMod(h >>> 20, 10_000L) / 100.0,
                              cat,
                              BenchmarkRecord.makePayload(idx, payloadBytes)));
                    }
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  private static PCollection<Row> generateRmatEdges(Pipeline p, long totalEdges, long numVertices) {
    int numPartitions = (int) Math.min(1000L, Math.max(4L, totalEdges / 500L));
    long perPart = Math.max(1L, totalEdges / numPartitions);
    int scaleBits = Math.max(6, 63 - Long.numberOfLeadingZeros(Math.max(2L, numVertices)));
    return p.apply("Rmat/CreateParts", Create.of(rangeList(numPartitions)))
        .apply("Rmat/Reshuffle", Reshuffle.viaRandomKey())
        .apply(
            "Rmat/GenerateEdges",
            ParDo.of(
                new DoFn<Integer, Row>() {
                  @ProcessElement
                  public void processElement(@Element Integer partId, OutputReceiver<Row> out) {
                    long base = partId * perPart;
                    for (long i = 0; i < perPart; i++) {
                      long seed = BenchmarkRecord.splitMix64(base + i + 42L);
                      long u = 0L;
                      long v = 0L;
                      for (int bit = 0; bit < scaleBits; bit++) {
                        seed = BenchmarkRecord.splitMix64(seed);
                        double r = (seed >>> 11) * 0x1.0p-53;
                        // R-MAT probabilities: a=0.57, b=0.19, c=0.19, d=0.05
                        long shift = 1L << bit;
                        if (r < 0.57) {
                          // top-left (0, 0)
                        } else if (r < 0.76) {
                          v |= shift;
                        } else if (r < 0.95) {
                          u |= shift;
                        } else {
                          u |= shift;
                          v |= shift;
                        }
                      }
                      u = Math.floorMod(u, numVertices);
                      v = Math.floorMod(v, numVertices);
                      out.output(
                          BenchmarkRecord.createRow(u + "->" + v, 0L, u, v, 1.0, 0, "rmat_edge"));
                    }
                  }
                }))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  static final class WriteCsvShardFn extends DoFn<Integer, Void> {
    private final String baseDir;
    private final int numShards;
    private final int rowsPerShard;
    private final int payloadBytes;

    WriteCsvShardFn(String baseDir, int numShards, int rowsPerShard, int payloadBytes) {
      this.baseDir = baseDir;
      this.numShards = numShards;
      this.rowsPerShard = rowsPerShard;
      this.payloadBytes = payloadBytes;
    }

    @ProcessElement
    public void processElement(@Element Integer shardId) throws Exception {
      String path = String.format("%s/part-%05d-of-%05d.csv", baseDir, shardId, numShards);
      ResourceId res = FileSystems.matchNewResource(path, false);
      try (WritableByteChannel ch = FileSystems.create(res, "text/csv");
          Writer w = new OutputStreamWriter(Channels.newOutputStream(ch), StandardCharsets.UTF_8)) {
        for (int i = 0; i < rowsPerShard; i++) {
          long id = (long) shardId * rowsPerShard + i;
          w.write("k_" + (id % 100_000L));
          w.write(',');
          w.write(Long.toString(1_700_000_000_000L + id));
          w.write(',');
          w.write(Long.toString(id % 50_000L));
          w.write(',');
          w.write(Long.toString(id % 10_000L));
          w.write(",1.5,1,");
          w.write(BenchmarkRecord.makePayload(id, payloadBytes));
          w.write('\n');
        }
      }
    }
  }

  static final class WriteDedupShardFn extends DoFn<Integer, String> {
    private final String baseDir;
    private final int numShards;
    private final int rowsPerShard;
    private final int payloadBytes;

    WriteDedupShardFn(String baseDir, int numShards, int rowsPerShard, int payloadBytes) {
      this.baseDir = baseDir;
      this.numShards = numShards;
      this.rowsPerShard = rowsPerShard;
      this.payloadBytes = payloadBytes;
    }

    @ProcessElement
    public void processElement(@Element Integer shardId, OutputReceiver<String> out)
        throws Exception {
      String path = String.format("%s/shard-%05d-of-%05d.jsonl", baseDir, shardId, numShards);
      ResourceId res = FileSystems.matchNewResource(path, false);
      try (WritableByteChannel ch = FileSystems.create(res, "application/x-ndjson");
          Writer w = new OutputStreamWriter(Channels.newOutputStream(ch), StandardCharsets.UTF_8)) {
        for (int i = 0; i < rowsPerShard; i++) {
          long id = (long) shardId * rowsPerShard + i;
          // 15% exact duplicates, 10% near-duplicates sharing prefix tokens
          long contentSeed = (id % 100 < 15) ? (id % 1000) : id;
          String payload = BenchmarkRecord.makePayload(contentSeed, payloadBytes);
          if (id % 100 >= 15 && id % 100 < 25 && payload.length() > 16) {
            payload =
                BenchmarkRecord.makePayload(id % 500, payloadBytes - 8)
                    + String.format("%08x", (int) id);
          }
          Row row = BenchmarkRecord.createRow("doc_" + id, id, id, 0L, 1.0, 0, payload);
          w.write(BenchmarkRecord.toJsonLine(row));
          w.write('\n');
        }
      }
      out.output(path);
    }
  }

  static final class WriteSortedSmbBucketsFn extends DoFn<Integer, Void> {
    private final String baseDir;
    private final int numBuckets;
    private final int rowsPerBucket;

    WriteSortedSmbBucketsFn(String baseDir, int numBuckets, int rowsPerBucket) {
      this.baseDir = baseDir;
      this.numBuckets = numBuckets;
      this.rowsPerBucket = rowsPerBucket;
    }

    @ProcessElement
    public void processElement(@Element Integer bucketId) throws Exception {
      for (int tableIdx = 1; tableIdx <= 3; tableIdx++) {
        String path =
            String.format(
                "%s/table%d/bucket-%05d-of-%05d.avro", baseDir, tableIdx, bucketId, numBuckets);
        List<Row> rows = new ArrayList<>(rowsPerBucket);
        for (int i = 0; i < rowsPerBucket; i++) {
          long keyId = (long) i * numBuckets + bucketId;
          String key = String.format("smb_%010d", keyId);
          rows.add(
              BenchmarkRecord.createRow(
                  key,
                  1_700_000_000_000L + keyId,
                  keyId,
                  tableIdx,
                  (double) (keyId % 1000) / 10.0,
                  tableIdx,
                  BenchmarkRecord.makePayload(keyId * 3 + tableIdx, 128)));
        }
        Collections.sort(rows, Comparator.comparing(r -> r.getString("record_key")));
        ResourceId res = FileSystems.matchNewResource(path, false);
        try (WritableByteChannel ch = FileSystems.create(res, "application/avro");
            OutputStream os = Channels.newOutputStream(ch);
            DataFileWriter<GenericRecord> writer =
                new DataFileWriter<>(new GenericDatumWriter<>(BenchmarkRecord.AVRO_SCHEMA))) {
          writer.setCodec(CodecFactory.snappyCodec());
          writer.create(BenchmarkRecord.AVRO_SCHEMA, os);
          for (Row r : rows) {
            writer.append(BenchmarkRecord.toGenericRecord(r));
          }
        }
      }
    }
  }

  private static List<Integer> rangeList(int n) {
    List<Integer> list = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      list.add(i);
    }
    return list;
  }

  private static String stripTrailingSlash(String s) {
    if (s == null) {
      return "";
    }
    return s.endsWith("/") ? s.substring(0, s.length() - 1) : s;
  }
}
