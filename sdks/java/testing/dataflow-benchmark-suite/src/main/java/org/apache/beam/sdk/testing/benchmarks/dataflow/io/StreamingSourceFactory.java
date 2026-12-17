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

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.QueryJobConfiguration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.extensions.gcp.options.GcpOptions;
import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage;
import org.apache.beam.sdk.io.gcp.spanner.SpannerIO;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.DataChangeRecord;
import org.apache.beam.sdk.io.kafka.KafkaIO;
import org.apache.beam.sdk.testing.benchmarks.dataflow.BenchmarkOptions;
import org.apache.beam.sdk.testing.benchmarks.dataflow.BenchmarkRecord;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Latest;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.PeriodicImpulse;
import org.apache.beam.sdk.transforms.Reify;
import org.apache.beam.sdk.transforms.Watch;
import org.apache.beam.sdk.transforms.windowing.AfterProcessingTime;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.Repeatedly;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.joda.time.Duration;
import org.joda.time.Instant;

/**
 * Pluggable streaming source adapters emitting canonical {@link BenchmarkRecord#BEAM_SCHEMA} rows.
 */
@SuppressWarnings({"nullness"})
public final class StreamingSourceFactory {

  private StreamingSourceFactory() {}

  public static PCollection<Row> readPrimary(Pipeline p, BenchmarkOptions opts, String name) {
    return readByKind(p, opts, opts.getSourceKind(), opts.getKafkaInputTopic(), name);
  }

  public static PCollection<Row> readByKind(
      Pipeline p, BenchmarkOptions opts, String kind, String kafkaTopic, String name) {
    switch (kind) {
      case "pubsub_read":
        return readPubsub(p, opts.getPubsubInputSubscription(), name);
      case "kafka_read_balanced":
      case "kafka_read_overpartitioned":
        return readKafka(
            p, opts.getKafkaBootstrapServers(), kafkaTopic, opts.getKafkaConsumerGroup(), name);
      case "gcs_file_watch":
        return readGcsContinuous(p, opts.getInputUri(), name);
      case "spanner_cdc_read":
        return readSpannerCdc(p, opts, name);
      default:
        throw new IllegalArgumentException("Unsupported Java streaming sourceKind: " + kind);
    }
  }

  public static PCollection<Row> readPubsub(Pipeline p, String subscription, String name) {
    return p.apply(
            name + "/PubsubRead",
            PubsubIO.readMessagesWithAttributes().fromSubscription(subscription))
        .apply(name + "/PubsubToRow", ParDo.of(new PubsubMessageToRowFn()))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  public static PCollection<Row> readKafka(
      Pipeline p, String bootstrapServers, String topic, String name) {
    return readKafka(p, bootstrapServers, topic, "", name);
  }

  public static PCollection<Row> readKafka(
      Pipeline p, String bootstrapServers, String topic, String consumerGroup, String name) {
    KafkaIO.Read<String, byte[]> read =
        KafkaIO.<String, byte[]>read()
            .withBootstrapServers(bootstrapServers)
            .withTopic(topic)
            .withKeyDeserializer(StringDeserializer.class)
            .withValueDeserializer(ByteArrayDeserializer.class);
    if (consumerGroup != null && !consumerGroup.isEmpty()) {
      read = read.withConsumerConfigUpdates(Collections.singletonMap("group.id", consumerGroup));
    }
    if (bootstrapServers != null && bootstrapServers.contains(".managedkafka.")) {
      read = read.withGCPApplicationDefaultCredentials();
    }
    return p.apply(name + "/KafkaRead", read.withoutMetadata())
        .apply(name + "/KafkaToRow", ParDo.of(new KafkaRecordToRowFn()))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  public static PCollection<Row> readGcsContinuous(Pipeline p, String filePattern, String name) {
    return p.apply(
            name + "/MatchContinuously",
            FileIO.match()
                .filepattern(filePattern)
                .continuously(
                    Duration.standardSeconds(5),
                    Watch.Growth.afterTimeSinceNewOutput(Duration.standardHours(2))))
        .apply(name + "/ReadMatches", FileIO.readMatches())
        .apply(name + "/ReadLines", TextIO.readFiles())
        .apply(
            name + "/LineToRow",
            MapElements.into(TypeDescriptor.of(Row.class)).via(BenchmarkRecord::fromJsonOrCsv))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  public static PCollection<Row> readSpannerCdc(Pipeline p, BenchmarkOptions opts, String name) {
    String projectId = opts.as(GcpOptions.class).getProject();
    return p.apply(
            name + "/SpannerCdcRead",
            SpannerIO.readChangeStream()
                .withProjectId(projectId)
                .withInstanceId(opts.getSpannerInstanceId())
                .withDatabaseId(opts.getSpannerDatabaseId())
                .withChangeStreamName(opts.getSpannerChangeStreamName())
                .withMetadataInstance(opts.getSpannerInstanceId())
                .withMetadataDatabase(opts.getSpannerMetadataDatabaseId()))
        .apply(name + "/CdcToRow", ParDo.of(new SpannerCdcToRowFn()))
        .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
  }

  /**
   * Builds the periodically refreshed broadcast reference lookup map (100 MB, 3-minute refresh)
   * used by S8, S9, and S21 via {@link PeriodicImpulse}.
   */
  public static PCollectionView<Map<String, String>> readPeriodicBigQueryLookup(
      Pipeline p, BenchmarkOptions opts, String name) {
    long refreshSec = Math.max(15L, opts.getSideInputRefreshSec());
    PCollection<Map<String, String>> rawMaps =
        p.apply(
                name + "/PeriodicImpulse",
                PeriodicImpulse.create()
                    .startAt(Instant.now())
                    .withInterval(Duration.standardSeconds(refreshSec)))
            .apply(
                name + "/GlobalRefreshWindow",
                Window.<Instant>into(new GlobalWindows())
                    .triggering(Repeatedly.forever(AfterProcessingTime.pastFirstElementInPane()))
                    .discardingFiredPanes())
            .apply(
                name + "/LoadBqReferenceTable",
                ParDo.of(new LoadReferenceMapDoFn(opts.getBigQueryLookupTable())));
    return asLatestLookupView(rawMaps, name);
  }

  /**
   * Collapses multiple periodic lookup map ticks in the global window to the latest map before
   * materializing the singleton side input view.
   */
  public static PCollectionView<Map<String, String>> asLatestLookupView(
      PCollection<Map<String, String>> rawMaps, String name) {
    return rawMaps
        .apply(name + "/ReifyTimestamps", Reify.timestamps())
        .apply(
            name + "/AsBroadcastSingletonMap",
            Combine.globally(Latest.<Map<String, String>>combineFn())
                .withoutDefaults()
                .asSingletonView());
  }

  static final class PubsubMessageToRowFn extends DoFn<PubsubMessage, Row> {
    @ProcessElement
    public void processElement(@Element PubsubMessage msg, OutputReceiver<Row> out) {
      Row parsed = BenchmarkRecord.fromBytes(msg.getPayload());
      String lateOffsetAttr =
          msg.getAttributeMap() != null ? msg.getAttributeMap().get("late_offset_ms") : null;
      if (lateOffsetAttr != null) {
        try {
          long offsetMs = Long.parseLong(lateOffsetAttr);
          out.outputWithTimestamp(parsed, Instant.now().minus(Duration.millis(offsetMs)));
          return;
        } catch (NumberFormatException ignored) {
          // fall through to normal emit
        }
      }
      out.output(parsed);
    }
  }

  static final class KafkaRecordToRowFn extends DoFn<KV<String, byte[]>, Row> {
    @ProcessElement
    public void processElement(@Element KV<String, byte[]> kv, OutputReceiver<Row> out) {
      Row parsed = BenchmarkRecord.fromBytes(kv.getValue());
      if (parsed.getString("record_key").isEmpty() && kv.getKey() != null) {
        parsed =
            BenchmarkRecord.createRow(
                kv.getKey(),
                parsed.getInt64("event_ts_ms"),
                parsed.getInt64("customer_id"),
                parsed.getInt64("item_id"),
                parsed.getDouble("metric_value"),
                parsed.getInt32("category"),
                parsed.getString("payload"));
      }
      out.output(parsed);
    }
  }

  static final class SpannerCdcToRowFn extends DoFn<DataChangeRecord, Row> {
    @ProcessElement
    public void processElement(@Element DataChangeRecord rec, OutputReceiver<Row> out) {
      String key =
          rec.getMods().isEmpty()
              ? rec.getServerTransactionId()
              : rec.getMods().get(0).getKeysJson();
      String payload =
          rec.getModType()
              + ":"
              + (rec.getMods().isEmpty() ? "" : rec.getMods().get(0).getNewValuesJson());
      long hash = BenchmarkRecord.hashString(key);
      out.output(
          BenchmarkRecord.createRow(
              key,
              rec.getCommitTimestamp().toSqlTimestamp().getTime(),
              Math.floorMod(hash, 10_000_000L),
              Math.floorMod(hash >>> 16, 100_000L),
              1.0,
              rec.getModType().ordinal(),
              payload));
    }
  }

  /** Refreshes the 100k-row BigQuery reference table (or deterministic fallback if empty). */
  static final class LoadReferenceMapDoFn extends DoFn<Instant, Map<String, String>> {
    private final String bqLookupTable;

    LoadReferenceMapDoFn(String bqLookupTable) {
      this.bqLookupTable = bqLookupTable == null ? "" : bqLookupTable.trim();
    }

    @ProcessElement
    public void processElement(@Element Instant tick, OutputReceiver<Map<String, String>> out)
        throws Exception {
      Map<String, String> lookup = new HashMap<>();
      if (!bqLookupTable.isEmpty()) {
        BigQuery bq = BigQueryOptions.getDefaultInstance().getService();
        String sqlTable = bqLookupTable.replace(':', '.');
        QueryJobConfiguration queryConfig =
            QueryJobConfiguration.newBuilder(
                    "SELECT record_key, payload FROM `" + sqlTable + "` LIMIT 100000")
                .build();
        for (FieldValueList row : bq.query(queryConfig).iterateAll()) {
          lookup.put(row.get(0).getStringValue(), row.get(1).getStringValue());
        }
      } else {
        for (int i = 0; i < 4096; i++) {
          lookup.put("key_" + i, "ref_" + tick.getMillis() + "_" + i);
        }
      }
      out.output(lookup);
    }
  }
}
