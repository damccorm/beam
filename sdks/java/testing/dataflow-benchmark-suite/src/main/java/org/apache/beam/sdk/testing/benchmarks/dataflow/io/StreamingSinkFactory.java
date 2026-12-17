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

import com.google.api.services.bigquery.model.TableRow;
import com.google.cloud.spanner.Mutation;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.generic.GenericRecord;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;
import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.bigquery.TableDestination;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
import org.apache.beam.sdk.io.gcp.spanner.SpannerIO;
import org.apache.beam.sdk.io.kafka.KafkaIO;
import org.apache.beam.sdk.io.parquet.ParquetIO;
import org.apache.beam.sdk.managed.Managed;
import org.apache.beam.sdk.testing.benchmarks.dataflow.BenchmarkOptions;
import org.apache.beam.sdk.testing.benchmarks.dataflow.BenchmarkRecord;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.joda.time.Duration;

/**
 * Pluggable streaming sink adapters consuming canonical {@link BenchmarkRecord#BEAM_SCHEMA} rows.
 */
@SuppressWarnings({"nullness"})
public final class StreamingSinkFactory {

  private StreamingSinkFactory() {}

  public static void writePrimary(PCollection<Row> rows, BenchmarkOptions opts, String name) {
    writeByKind(
        rows,
        opts,
        opts.getSinkKind(),
        opts.getBigQueryOutputTable(),
        opts.getPubsubOutputTopic(),
        name);
  }

  public static void writeByKind(
      PCollection<Row> rows,
      BenchmarkOptions opts,
      String kind,
      String bqTable,
      String pubsubTopic,
      String name) {
    switch (kind) {
      case "bq_swa_eo":
        writeBigQuerySwaEo(rows, bqTable, opts, name);
        break;
      case "bq_swa_alo":
        writeBigQuerySwaAlo(rows, bqTable, name);
        break;
      case "bq_streaming_inserts":
        writeBigQueryStreamingInserts(rows, bqTable, name);
        break;
      case "bq_streaming_file_loads":
        writeBigQueryStreamingFileLoads(rows, bqTable, opts.getBqFileLoadsTriggerSec(), name);
        break;
      case "pubsub_write":
        writePubsub(rows, pubsubTopic, name);
        break;
      case "bigtable_write":
        BatchSinkFactory.writeBigtable(rows, opts, name);
        break;
      case "spanner_write":
        writeSpanner(rows, opts, name);
        break;
      case "windowed_gcs_write_files":
        writeWindowedParquet(rows, opts.getOutputUri(), opts.getOutputShards(), name);
        break;
      case "kafka_write_eos":
        writeKafkaEos(rows, opts, name);
        break;
      case "iceberg_write":
        writeStreamingIceberg(rows, opts, name);
        break;
      default:
        throw new IllegalArgumentException("Unsupported Java streaming sinkKind: " + kind);
    }
  }

  public static void writeBigQuerySwaEo(
      PCollection<Row> rows, String tableSpec, BenchmarkOptions opts, String name) {
    BigQueryIO.Write<TableRow> write =
        BigQueryIO.writeTableRows()
            .to(tableSpec)
            .withSchema(BenchmarkRecord.bigQuerySchema())
            .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_IF_NEEDED)
            .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND)
            .withMethod(BigQueryIO.Write.Method.STORAGE_WRITE_API)
            .withTriggeringFrequency(Duration.standardSeconds(opts.getBqTriggeringFrequencySec()));
    if (opts.getBqAutoSharding()) {
      write = write.withAutoSharding();
    } else {
      write = write.withNumStorageWriteApiStreams(opts.getBqStorageWriteStreams());
    }
    rows.apply(
            name + "/ToTableRow",
            MapElements.into(TypeDescriptor.of(TableRow.class)).via(BenchmarkRecord::toTableRow))
        .apply(name + "/BqSwaEoWrite", write);
  }

  /** S15: Skewed 50/25/15/7/3% dynamic BigQuery destinations with AutoSharding enabled. */
  public static void writeBigQueryDynamicAutoSharding(
      PCollection<Row> rows, String tablePrefix, int triggeringSec, String name) {
    rows.apply(
            name + "/ToTableRow",
            MapElements.into(TypeDescriptor.of(TableRow.class)).via(BenchmarkRecord::toTableRow))
        .apply(
            name + "/BqDynamicAutoShardingWrite",
            BigQueryIO.writeTableRows()
                .to(
                    val -> {
                      TableRow tr = val.getValue();
                      String key =
                          tr != null && tr.get("record_key") != null
                              ? tr.get("record_key").toString()
                              : "";
                      int pct = (int) Math.floorMod(BenchmarkRecord.hashString(key), 100L);
                      int destIdx;
                      if (pct < 50) {
                        destIdx = 0;
                      } else if (pct < 75) {
                        destIdx = 1;
                      } else if (pct < 90) {
                        destIdx = 2;
                      } else if (pct < 97) {
                        destIdx = 3;
                      } else {
                        destIdx = 4;
                      }
                      return new TableDestination(
                          tablePrefix + "_dest_" + destIdx, "Skewed dynamic dest " + destIdx);
                    })
                .withSchema(BenchmarkRecord.bigQuerySchema())
                .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_IF_NEEDED)
                .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND)
                .withMethod(BigQueryIO.Write.Method.STORAGE_WRITE_API)
                .withAutoSharding()
                .withTriggeringFrequency(Duration.standardSeconds(triggeringSec)));
  }

  public static void writeBigQuerySwaAlo(PCollection<Row> rows, String tableSpec, String name) {
    rows.apply(
            name + "/ToTableRow",
            MapElements.into(TypeDescriptor.of(TableRow.class)).via(BenchmarkRecord::toTableRow))
        .apply(
            name + "/BqSwaAloWrite",
            BigQueryIO.writeTableRows()
                .to(tableSpec)
                .withSchema(BenchmarkRecord.bigQuerySchema())
                .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_IF_NEEDED)
                .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND)
                .withMethod(BigQueryIO.Write.Method.STORAGE_API_AT_LEAST_ONCE));
  }

  public static void writeBigQueryStreamingInserts(
      PCollection<Row> rows, String tableSpec, String name) {
    rows.apply(
            name + "/ToTableRow",
            MapElements.into(TypeDescriptor.of(TableRow.class)).via(BenchmarkRecord::toTableRow))
        .apply(
            name + "/BqStreamingInserts",
            BigQueryIO.writeTableRows()
                .to(tableSpec)
                .withSchema(BenchmarkRecord.bigQuerySchema())
                .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_IF_NEEDED)
                .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND)
                .withMethod(BigQueryIO.Write.Method.STREAMING_INSERTS));
  }

  public static void writeBigQueryStreamingFileLoads(
      PCollection<Row> rows, String tableSpec, int triggerSec, String name) {
    rows.apply(
            name + "/ToTableRow",
            MapElements.into(TypeDescriptor.of(TableRow.class)).via(BenchmarkRecord::toTableRow))
        .apply(
            name + "/BqStreamingFileLoads",
            BigQueryIO.writeTableRows()
                .to(tableSpec)
                .withSchema(BenchmarkRecord.bigQuerySchema())
                .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_IF_NEEDED)
                .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND)
                .withMethod(BigQueryIO.Write.Method.FILE_LOADS)
                .withTriggeringFrequency(Duration.standardSeconds(triggerSec))
                .withNumFileShards(32));
  }

  public static void writePubsub(PCollection<Row> rows, String topic, String name) {
    rows.apply(
            name + "/ToJson",
            MapElements.into(TypeDescriptors.strings()).via(BenchmarkRecord::toJsonLine))
        .apply(name + "/PubsubWrite", PubsubIO.writeStrings().to(topic));
  }

  public static void writeSpanner(PCollection<Row> rows, BenchmarkOptions opts, String name) {
    String table = opts.getSpannerTable();
    rows.apply(name + "/ToSpannerMutation", ParDo.of(new RowToSpannerMutationFn(table)))
        .apply(
            name + "/SpannerWrite",
            SpannerIO.write()
                .withInstanceId(opts.getSpannerInstanceId())
                .withDatabaseId(opts.getSpannerDatabaseId())
                .withBatchSizeBytes(1024L * 1024L));
  }

  public static void writeWindowedParquet(
      PCollection<Row> rows, String outputUri, int numShards, String name) {
    rows.apply(
            name + "/ToGenericRecord",
            MapElements.into(TypeDescriptor.of(GenericRecord.class))
                .via(BenchmarkRecord::toGenericRecord))
        .setCoder(AvroCoder.of(BenchmarkRecord.AVRO_SCHEMA))
        .apply(
            name + "/WindowedParquetWrite",
            FileIO.<GenericRecord>write()
                .via(
                    ParquetIO.sink(BenchmarkRecord.AVRO_SCHEMA)
                        .withCompressionCodec(CompressionCodecName.SNAPPY))
                .to(outputUri)
                .withNumShards(numShards)
                .withSuffix(".parquet"));
  }

  public static void writeKafkaEos(PCollection<Row> rows, BenchmarkOptions opts, String name) {
    String bootstrap = opts.getKafkaBootstrapServers();
    KafkaIO.Write<String, byte[]> write =
        KafkaIO.<String, byte[]>write()
            .withBootstrapServers(bootstrap)
            .withTopic(opts.getKafkaOutputTopic())
            .withKeySerializer(StringSerializer.class)
            .withValueSerializer(ByteArraySerializer.class);
    if (bootstrap != null && bootstrap.contains(".managedkafka.")) {
      write = write.withGCPApplicationDefaultCredentials();
    } else {
      write = write.withEOS(64, "eos-sink");
    }
    rows.apply(
            name + "/ToKafkaKv",
            MapElements.into(
                    TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptor.of(byte[].class)))
                .via(r -> KV.of(r.getString("record_key"), BenchmarkRecord.toBytes(r))))
        .apply(name + "/KafkaEosWrite", write);
  }

  public static void writeStreamingIceberg(
      PCollection<Row> rows, BenchmarkOptions opts, String name) {
    Map<String, Object> catalogProps = new HashMap<>();
    catalogProps.put("type", "hadoop");
    catalogProps.put("warehouse", opts.getIcebergWarehouse());
    catalogProps.put("io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO");

    Map<String, String> confProps = new HashMap<>();
    confProps.put("fs.gs.auth.type", "APPLICATION_DEFAULT");

    Map<String, Object> config = new HashMap<>();
    config.put("table", opts.getIcebergOutputTable());
    config.put("catalog_name", opts.getIcebergCatalogName());
    config.put("catalog_properties", catalogProps);
    config.put("config_properties", confProps);
    config.put("triggering_frequency_seconds", opts.getIcebergTriggeringFrequencySec());

    PCollectionRowTuple.of(Managed.ManagedTransform.INPUT, rows)
        .apply(
            name + "/ManagedStreamingIcebergWrite",
            Managed.write(Managed.ICEBERG).withConfig(config));
  }

  static final class RowToSpannerMutationFn extends DoFn<Row, Mutation> {
    private final String tableName;

    RowToSpannerMutationFn(String tableName) {
      this.tableName = tableName;
    }

    @ProcessElement
    public void processElement(@Element Row row, OutputReceiver<Mutation> out) {
      out.output(
          Mutation.newInsertOrUpdateBuilder(tableName)
              .set("record_key")
              .to(row.getString("record_key"))
              .set("event_ts_ms")
              .to(row.getInt64("event_ts_ms"))
              .set("customer_id")
              .to(row.getInt64("customer_id"))
              .set("item_id")
              .to(row.getInt64("item_id"))
              .set("metric_value")
              .to(row.getDouble("metric_value"))
              .set("category")
              .to(row.getInt32("category"))
              .set("payload")
              .to(row.getString("payload"))
              .build());
    }
  }
}
