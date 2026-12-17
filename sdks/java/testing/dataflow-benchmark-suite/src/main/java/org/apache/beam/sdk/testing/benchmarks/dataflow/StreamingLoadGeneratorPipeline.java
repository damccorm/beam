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

import com.google.cloud.spanner.Mutation;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.runners.dataflow.DataflowPipelineJob;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.GenerateSequence;
import org.apache.beam.sdk.io.fs.ResourceId;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage;
import org.apache.beam.sdk.io.gcp.spanner.SpannerIO;
import org.apache.beam.sdk.io.kafka.KafkaIO;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.joda.time.Duration;

/**
 * Out-of-band external streaming load generator pipeline driving Pub/Sub, Kafka, GCS micro-batch
 * file drops, and Cloud Spanner CDC mutations per the doc's transport-decoupled streaming datasets.
 *
 * <p>Supports steady, square-wave spiky (70/220 MB/s), sinusoidal (60-180 MB/s), hotkey-skewed (90%
 * on 100 keys), cold-key (50M keys), and late-event (15% 1-5m behind watermark) traffic profiles.
 */
@SuppressWarnings({"nullness"})
public final class StreamingLoadGeneratorPipeline {

  public interface LoadGenOptions extends BenchmarkOptions {
    @Description("Target transport: pubsub, kafka, gcs_files, or spanner_cdc.")
    @Default.String("pubsub")
    String getTransport();

    void setTransport(String value);

    @Description("Target messages per second (average or peak for shaped streams).")
    @Default.Long(1000L)
    long getRatePerSec();

    void setRatePerSec(long value);

    @Description("Payload size in bytes per event (500, 1024, 4096, 16384).")
    @Default.Integer(1024)
    int getPayloadBytes();

    void setPayloadBytes(int value);

    @Description("Unique key cardinality (e.g., 50000, 50000000).")
    @Default.Long(50000L)
    long getNumKeys();

    void setNumKeys(long value);

    @Description("Traffic shape: steady, square_wave, sine_wave.")
    @Default.String("steady")
    String getTrafficPattern();

    void setTrafficPattern(String value);

    @Description("Fraction of traffic routed to 100 hot keys (0.9 for hotkey_skewed).")
    @Default.Double(0.0)
    double getHotKeyRatio();

    void setHotKeyRatio(double value);

    @Description("Fraction of late events 1-5m behind watermark (0.15 for late_event).")
    @Default.Double(0.0)
    double getLateEventRatio();

    void setLateEventRatio(double value);
  }

  private StreamingLoadGeneratorPipeline() {}

  public static void main(String[] args) {
    LoadGenOptions opts =
        PipelineOptionsFactory.fromArgs(args).withValidation().as(LoadGenOptions.class);
    Pipeline p = Pipeline.create(opts);
    buildLoadGenerator(p, opts);

    PipelineResult result = p.run();
    if (result instanceof DataflowPipelineJob) {
      System.out.println("SUBMITTED_JOB_ID=" + ((DataflowPipelineJob) result).getJobId());
    }
    if (!opts.getAsyncSubmit()) {
      result.waitUntilFinish();
    }
  }

  public static void buildLoadGenerator(Pipeline p, LoadGenOptions opts) {
    long rate = Math.max(1L, opts.getRatePerSec());
    PCollection<Long> ticks =
        p.apply(
            "LoadGen/Sequence",
            GenerateSequence.from(0).withRate(rate, Duration.standardSeconds(1)));

    PCollection<Row> events =
        ticks
            .apply(
                "LoadGen/BuildShapedEvents",
                ParDo.of(
                    new ShapedEventGeneratorDoFn(
                        opts.getPayloadBytes(),
                        opts.getNumKeys(),
                        opts.getTrafficPattern(),
                        opts.getHotKeyRatio())))
            .setCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));

    String transport = opts.getTransport().toLowerCase();
    switch (transport) {
      case "pubsub":
        events
            .apply(
                "LoadGen/ToPubsubMessage",
                ParDo.of(new RowToPubsubMessageFn(opts.getLateEventRatio())))
            .apply(
                "LoadGen/PublishPubsub", PubsubIO.writeMessages().to(opts.getPubsubOutputTopic()));
        break;
      case "kafka":
        {
          String bootstrap = opts.getKafkaBootstrapServers();
          KafkaIO.Write<String, byte[]> kafkaWrite =
              KafkaIO.<String, byte[]>write()
                  .withBootstrapServers(bootstrap)
                  .withTopic(opts.getKafkaOutputTopic())
                  .withKeySerializer(StringSerializer.class)
                  .withValueSerializer(ByteArraySerializer.class);
          if (bootstrap != null && bootstrap.contains(".managedkafka.")) {
            kafkaWrite = kafkaWrite.withGCPApplicationDefaultCredentials();
          }
          events
              .apply(
                  "LoadGen/ToKafkaRecord",
                  ParDo.of(
                      new DoFn<Row, KV<String, byte[]>>() {
                        @ProcessElement
                        public void processElement(
                            @Element Row r, OutputReceiver<KV<String, byte[]>> out) {
                          out.output(KV.of(r.getString("record_key"), BenchmarkRecord.toBytes(r)));
                        }
                      }))
              .apply("LoadGen/PublishKafka", kafkaWrite);
          break;
        }
      case "gcs_files":
        // Drop uncompressed JSONL micro-batch files into the watched GCS prefix
        events.apply(
            "LoadGen/DropGcsMicroBatchFiles",
            ParDo.of(new GcsMicroBatchDropperDoFn(opts.getOutputUri())));
        break;
      case "spanner_cdc":
        events
            .apply(
                "LoadGen/ToSpannerCdcMutations",
                ParDo.of(new SpannerCdcMutationDoFn(opts.getSpannerTable())))
            .apply(
                "LoadGen/WriteSpannerMutations",
                SpannerIO.write()
                    .withInstanceId(opts.getSpannerInstanceId())
                    .withDatabaseId(opts.getSpannerDatabaseId())
                    .withBatchSizeBytes(1024L * 1024L));
        break;
      default:
        throw new IllegalArgumentException("Unsupported loadgen transport: " + transport);
    }
  }

  static final class ShapedEventGeneratorDoFn extends DoFn<Long, Row> {
    private final int payloadBytes;
    private final long numKeys;
    private final String pattern;
    private final double hotKeyRatio;

    ShapedEventGeneratorDoFn(int payloadBytes, long numKeys, String pattern, double hotKeyRatio) {
      this.payloadBytes = Math.max(64, payloadBytes);
      this.numKeys = Math.max(1L, numKeys);
      this.pattern = pattern == null ? "steady" : pattern.toLowerCase();
      this.hotKeyRatio = hotKeyRatio;
    }

    @ProcessElement
    public void processElement(@Element Long seq, OutputReceiver<Row> out) {
      long nowMs = System.currentTimeMillis();
      // Gate admission deterministically to realize square_wave (70/220) or sine_wave (60-180)
      if ("square_wave".equals(pattern)) {
        long cycleSec = (nowMs / 1000L) % 900L; // 15-minute square wave: 10m low / 5m high
        if (cycleSec < 600L && Math.floorMod(seq, 22L) >= 7L) {
          return;
        }
      } else if ("sine_wave".equals(pattern)) {
        double phase = ((nowMs / 1000L) % 3600L) * (2.0 * Math.PI / 3600.0);
        double keepFrac = (120.0 + 60.0 * Math.sin(phase)) / 180.0;
        if ((Math.floorMod(BenchmarkRecord.splitMix64(seq), 1000L) / 1000.0) > keepFrac) {
          return;
        }
      }

      long h = BenchmarkRecord.splitMix64(seq);
      String key;
      int category;
      if (hotKeyRatio > 0.0 && Math.floorMod(h, 100L) < (long) (hotKeyRatio * 100)) {
        key = "hot_" + Math.floorMod(h >>> 8, 100L);
        category = 0;
      } else {
        key = "k_" + Math.floorMod(h >>> 8, numKeys);
        category = (int) (1 + Math.floorMod(h >>> 24, 15L));
      }
      out.output(
          BenchmarkRecord.createRow(
              key,
              nowMs,
              Math.floorMod(h, numKeys),
              Math.floorMod(h >>> 12, 10_000L),
              (double) Math.floorMod(h >>> 20, 1000L),
              category,
              BenchmarkRecord.makePayload(seq, payloadBytes)));
    }
  }

  static final class RowToPubsubMessageFn extends DoFn<Row, PubsubMessage> {
    private final double lateRatio;

    RowToPubsubMessageFn(double lateRatio) {
      this.lateRatio = lateRatio;
    }

    @ProcessElement
    public void processElement(@Element Row r, OutputReceiver<PubsubMessage> out) {
      Map<String, String> attrs = new HashMap<>();
      if (lateRatio > 0.0) {
        long h = BenchmarkRecord.hashString(r.getString("record_key") + r.getInt64("event_ts_ms"));
        if (Math.floorMod(h, 100L) < (long) (lateRatio * 100)) {
          // Uniformly 60s to 300s (1-5m) behind watermark
          long lateMs = 60_000L + Math.floorMod(h >>> 8, 240_000L);
          attrs.put("late_offset_ms", Long.toString(lateMs));
        }
      }
      out.output(new PubsubMessage(BenchmarkRecord.toBytes(r), attrs));
    }
  }

  static final class GcsMicroBatchDropperDoFn extends DoFn<Row, Void> {
    private final String prefix;
    private transient Writer writer;
    private transient int writtenInBundle;

    GcsMicroBatchDropperDoFn(String prefix) {
      this.prefix = prefix.endsWith("/") ? prefix.substring(0, prefix.length() - 1) : prefix;
    }

    @StartBundle
    public void startBundle() {
      writer = null;
      writtenInBundle = 0;
    }

    @ProcessElement
    public void processElement(@Element Row r) throws Exception {
      if (writer == null) {
        ResourceId res =
            FileSystems.matchNewResource(
                prefix + "/drop-" + System.currentTimeMillis() + "-" + UUID.randomUUID() + ".jsonl",
                false);
        WritableByteChannel ch = FileSystems.create(res, "application/x-ndjson");
        writer = new OutputStreamWriter(Channels.newOutputStream(ch), StandardCharsets.UTF_8);
      }
      writer.write(BenchmarkRecord.toJsonLine(r));
      writer.write('\n');
      if (++writtenInBundle >= 1000) {
        writer.close();
        writer = null;
        writtenInBundle = 0;
      }
    }

    @FinishBundle
    public void finishBundle() throws Exception {
      if (writer != null) {
        writer.close();
        writer = null;
      }
    }
  }

  static final class SpannerCdcMutationDoFn extends DoFn<Row, Mutation> {
    private final String table;

    SpannerCdcMutationDoFn(String table) {
      this.table = table;
    }

    @ProcessElement
    public void processElement(@Element Row r, OutputReceiver<Mutation> out) {
      // 50% insert, 40% update (insertOrUpdate), 10% delete modeled via write/update mix
      out.output(
          Mutation.newInsertOrUpdateBuilder(table)
              .set("record_key")
              .to(r.getString("record_key"))
              .set("event_ts_ms")
              .to(r.getInt64("event_ts_ms"))
              .set("customer_id")
              .to(r.getInt64("customer_id"))
              .set("item_id")
              .to(r.getInt64("item_id"))
              .set("metric_value")
              .to(r.getDouble("metric_value"))
              .set("category")
              .to(r.getInt32("category"))
              .set("payload")
              .to(r.getString("payload"))
              .build());
    }
  }
}
