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

import com.google.bigtable.v2.Mutation;
import com.google.protobuf.ByteString;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.generic.GenericRecord;
import org.apache.beam.runners.dataflow.options.DataflowPipelineOptions;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;
import org.apache.beam.sdk.extensions.avro.io.AvroIO;
import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.fs.ResourceId;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.bigtable.BigtableIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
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
import org.apache.parquet.hadoop.metadata.CompressionCodecName;

/** Pluggable batch sink adapters consuming canonical {@link BenchmarkRecord#BEAM_SCHEMA} rows. */
@SuppressWarnings({"nullness"})
public final class BatchSinkFactory {

  private BatchSinkFactory() {}

  public static void writePrimary(
      PCollection<Row> rows, BenchmarkOptions opts, String stagePrefix) {
    writeByKind(
        rows,
        opts,
        opts.getSinkKind(),
        opts.getOutputUri(),
        opts.getBigQueryOutputTable(),
        stagePrefix);
  }

  public static void writeByKind(
      PCollection<Row> rows,
      BenchmarkOptions opts,
      String kind,
      String outputUri,
      String bqTable,
      String stagePrefix) {
    switch (kind) {
      case "gcs_write_files":
        writeGcsFiles(rows, outputUri, opts.getOutputFormat(), stagePrefix);
        break;
      case "bq_file_loads":
        writeBigQuery(rows, bqTable, BigQueryIO.Write.Method.FILE_LOADS, stagePrefix);
        break;
      case "bq_storage_write_batch":
        writeBigQuery(rows, bqTable, BigQueryIO.Write.Method.STORAGE_WRITE_API, stagePrefix);
        break;
      case "bigtable_write":
        writeBigtable(rows, opts, stagePrefix);
        break;
      case "iceberg_write":
        writeIceberg(rows, opts, stagePrefix);
        break;
      case "pubsub_batch_publish":
        writePubsub(rows, opts.getPubsubOutputTopic(), stagePrefix);
        break;
      case "custom_dofn_sink":
        writeCustomGcsArtifacts(rows, outputUri, stagePrefix);
        break;
      case "dlq_sink":
        writeDlq(rows, opts.getDlqUri(), opts.getPubsubDlqTopic(), stagePrefix);
        break;
      default:
        throw new IllegalArgumentException("Unsupported Java batch sinkKind: " + kind);
    }
  }

  public static void writeGcsFiles(
      PCollection<Row> rows, String outputUri, String format, String name) {
    String fmt = format == null ? "parquet" : format.toLowerCase();
    if ("avro".equals(fmt)) {
      rows.apply(
              name + "/ToGenericRecord",
              MapElements.into(TypeDescriptor.of(GenericRecord.class))
                  .via(BenchmarkRecord::toGenericRecord))
          .setCoder(AvroCoder.of(BenchmarkRecord.AVRO_SCHEMA))
          .apply(
              name + "/AvroWrite",
              AvroIO.writeGenericRecords(BenchmarkRecord.AVRO_SCHEMA)
                  .to(outputUri + "/part")
                  .withSuffix(".avro")
                  .withCodec(CodecFactory.snappyCodec()));
    } else if ("jsonl".equals(fmt) || "text".equals(fmt) || "csv".equals(fmt)) {
      rows.apply(
              name + "/ToJson",
              MapElements.into(TypeDescriptors.strings()).via(BenchmarkRecord::toJsonLine))
          .apply(name + "/TextWrite", TextIO.write().to(outputUri + "/part").withSuffix(".jsonl"));
    } else {
      rows.apply(
              name + "/ToGenericRecord",
              MapElements.into(TypeDescriptor.of(GenericRecord.class))
                  .via(BenchmarkRecord::toGenericRecord))
          .setCoder(AvroCoder.of(BenchmarkRecord.AVRO_SCHEMA))
          .apply(
              name + "/ParquetWrite",
              FileIO.<GenericRecord>write()
                  .via(
                      ParquetIO.sink(BenchmarkRecord.AVRO_SCHEMA)
                          .withCompressionCodec(CompressionCodecName.SNAPPY))
                  .to(outputUri)
                  .withSuffix(".parquet"));
    }
  }

  public static void writeBigQuery(
      PCollection<Row> rows, String tableSpec, BigQueryIO.Write.Method method, String name) {
    rows.apply(
            name + "/ToTableRow",
            MapElements.into(
                    TypeDescriptor.of(com.google.api.services.bigquery.model.TableRow.class))
                .via(BenchmarkRecord::toTableRow))
        .apply(
            name + "/BqWrite",
            BigQueryIO.writeTableRows()
                .to(tableSpec)
                .withSchema(BenchmarkRecord.bigQuerySchema())
                .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_IF_NEEDED)
                .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_TRUNCATE)
                .withMethod(method));
  }

  public static void writeBigtable(PCollection<Row> rows, BenchmarkOptions opts, String name) {
    String btProject =
        opts.getBigtableProjectId().isEmpty()
            ? opts.as(DataflowPipelineOptions.class).getProject()
            : opts.getBigtableProjectId();
    rows.apply(name + "/ToBigtableMutations", ParDo.of(new RowToBigtableMutationFn()))
        .apply(
            name + "/BigtableWrite",
            BigtableIO.write()
                .withProjectId(btProject)
                .withInstanceId(opts.getBigtableInstanceId())
                .withTableId(opts.getBigtableOutputTableId()));
  }

  public static void writeIceberg(PCollection<Row> rows, BenchmarkOptions opts, String name) {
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

    PCollectionRowTuple.of(Managed.ManagedTransform.INPUT, rows)
        .apply(name + "/ManagedIcebergWrite", Managed.write(Managed.ICEBERG).withConfig(config));
  }

  public static void writePubsub(PCollection<Row> rows, String topic, String name) {
    rows.apply(
            name + "/ToJson",
            MapElements.into(TypeDescriptors.strings()).via(BenchmarkRecord::toJsonLine))
        .apply(name + "/PubsubPublish", PubsubIO.writeStrings().to(topic));
  }

  public static void writeCustomGcsArtifacts(PCollection<Row> rows, String outputUri, String name) {
    rows.apply(
        name + "/CustomGcsArtifactWriterDoFn", ParDo.of(new CustomGcsBundleWriterFn(outputUri)));
  }

  public static void writeDlq(
      PCollection<Row> dlqRows, String dlqUri, String pubsubDlqTopic, String name) {
    if (pubsubDlqTopic != null && !pubsubDlqTopic.isEmpty()) {
      writePubsub(dlqRows, pubsubDlqTopic, name + "/DlqPubsub");
    } else if (dlqUri != null && !dlqUri.isEmpty()) {
      dlqRows
          .apply(
              name + "/DlqToJson",
              MapElements.into(TypeDescriptors.strings()).via(BenchmarkRecord::toJsonLine))
          .apply(
              name + "/DlqGcsWrite",
              TextIO.write().to(dlqUri + "/dlq").withSuffix(".jsonl").withNumShards(4));
    }
  }

  static final class RowToBigtableMutationFn extends DoFn<Row, KV<ByteString, Iterable<Mutation>>> {
    @ProcessElement
    public void processElement(
        @Element Row row, OutputReceiver<KV<ByteString, Iterable<Mutation>>> out) {
      ByteString key = ByteString.copyFromUtf8(row.getString("record_key"));
      Mutation mutation =
          Mutation.newBuilder()
              .setSetCell(
                  Mutation.SetCell.newBuilder()
                      .setFamilyName("cf")
                      .setColumnQualifier(ByteString.copyFromUtf8("payload"))
                      .setTimestampMicros(Math.max(1000L, row.getInt64("event_ts_ms") * 1000L))
                      .setValue(ByteString.copyFromUtf8(row.getString("payload"))))
              .build();
      out.output(KV.of(key, Collections.singletonList(mutation)));
    }
  }

  /** Idempotent per-bundle custom GCS writer representing B5/B6 DoFn-only sinks. */
  static final class CustomGcsBundleWriterFn extends DoFn<Row, Void> {
    private final String outputPrefix;
    private transient Writer writer;

    CustomGcsBundleWriterFn(String outputPrefix) {
      this.outputPrefix =
          outputPrefix.endsWith("/")
              ? outputPrefix.substring(0, outputPrefix.length() - 1)
              : outputPrefix;
    }

    @StartBundle
    public void startBundle() throws Exception {
      ResourceId res =
          FileSystems.matchNewResource(
              outputPrefix + "/artifact-" + UUID.randomUUID() + ".jsonl", false);
      WritableByteChannel channel = FileSystems.create(res, "application/x-ndjson");
      writer = new OutputStreamWriter(Channels.newOutputStream(channel), StandardCharsets.UTF_8);
    }

    @ProcessElement
    public void processElement(@Element Row row) throws Exception {
      writer.write(BenchmarkRecord.toJsonLine(row));
      writer.write('\n');
    }

    @FinishBundle
    public void finishBundle() throws Exception {
      if (writer != null) {
        writer.close();
        writer = null;
      }
    }
  }
}
