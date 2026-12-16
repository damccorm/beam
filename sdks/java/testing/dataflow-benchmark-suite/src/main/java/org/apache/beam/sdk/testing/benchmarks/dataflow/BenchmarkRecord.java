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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Base64;
import java.util.BitSet;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.values.Row;

/**
 * Canonical record schema, serialization helpers, deterministic hashing, and Bloom filter combiner
 * shared across all Java batch and streaming benchmarks.
 */
@SuppressWarnings({"nullness"})
public final class BenchmarkRecord {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private BenchmarkRecord() {}

  /** Canonical Beam Schema for uniform Row-based interchange across connectors and topologies. */
  public static final org.apache.beam.sdk.schemas.Schema BEAM_SCHEMA =
      org.apache.beam.sdk.schemas.Schema.builder()
          .addStringField("record_key")
          .addInt64Field("event_ts_ms")
          .addInt64Field("customer_id")
          .addInt64Field("item_id")
          .addDoubleField("metric_value")
          .addInt32Field("category")
          .addStringField("payload")
          .build();

  /** Matching Avro Schema for ParquetIO and AvroIO batch/streaming sources and sinks. */
  public static final String AVRO_SCHEMA_JSON =
      "{"
          + "\"type\":\"record\","
          + "\"name\":\"BenchmarkEvent\","
          + "\"namespace\":\"org.apache.beam.sdk.testing.benchmarks.dataflow\","
          + "\"fields\":["
          + "{\"name\":\"record_key\",\"type\":\"string\"},"
          + "{\"name\":\"event_ts_ms\",\"type\":\"long\"},"
          + "{\"name\":\"customer_id\",\"type\":\"long\"},"
          + "{\"name\":\"item_id\",\"type\":\"long\"},"
          + "{\"name\":\"metric_value\",\"type\":\"double\"},"
          + "{\"name\":\"category\",\"type\":\"int\"},"
          + "{\"name\":\"payload\",\"type\":\"string\"}"
          + "]}";

  public static final Schema AVRO_SCHEMA = new Schema.Parser().parse(AVRO_SCHEMA_JSON);

  /** Matching BigQuery TableSchema. */
  public static TableSchema bigQuerySchema() {
    List<TableFieldSchema> fields =
        Arrays.asList(
            new TableFieldSchema().setName("record_key").setType("STRING"),
            new TableFieldSchema().setName("event_ts_ms").setType("INT64"),
            new TableFieldSchema().setName("customer_id").setType("INT64"),
            new TableFieldSchema().setName("item_id").setType("INT64"),
            new TableFieldSchema().setName("metric_value").setType("FLOAT64"),
            new TableFieldSchema().setName("category").setType("INT64"),
            new TableFieldSchema().setName("payload").setType("STRING"));
    return new TableSchema().setFields(fields);
  }

  public static Row createRow(
      String key,
      long eventTsMs,
      long customerId,
      long itemId,
      double metricValue,
      int category,
      String payload) {
    return Row.withSchema(BEAM_SCHEMA)
        .withFieldValue("record_key", key == null ? "" : key)
        .withFieldValue("event_ts_ms", eventTsMs)
        .withFieldValue("customer_id", customerId)
        .withFieldValue("item_id", itemId)
        .withFieldValue("metric_value", metricValue)
        .withFieldValue("category", category)
        .withFieldValue("payload", payload == null ? "" : payload)
        .build();
  }

  public static GenericRecord toGenericRecord(Row row) {
    GenericRecord rec = new GenericData.Record(AVRO_SCHEMA);
    rec.put("record_key", row.getString("record_key"));
    rec.put("event_ts_ms", row.getInt64("event_ts_ms"));
    rec.put("customer_id", row.getInt64("customer_id"));
    rec.put("item_id", row.getInt64("item_id"));
    rec.put("metric_value", row.getDouble("metric_value"));
    rec.put("category", row.getInt32("category"));
    rec.put("payload", row.getString("payload"));
    return rec;
  }

  public static Row fromGenericRecord(GenericRecord rec) {
    Object keyObj = rec.get("record_key");
    Object tsObj = rec.get("event_ts_ms");
    Object custObj = rec.get("customer_id");
    Object itemObj = rec.get("item_id");
    Object valObj = rec.get("metric_value");
    Object catObj = rec.get("category");
    Object payloadObj = rec.get("payload");
    return createRow(
        keyObj == null ? "" : keyObj.toString(),
        tsObj instanceof Number ? ((Number) tsObj).longValue() : 0L,
        custObj instanceof Number ? ((Number) custObj).longValue() : 0L,
        itemObj instanceof Number ? ((Number) itemObj).longValue() : 0L,
        valObj instanceof Number ? ((Number) valObj).doubleValue() : 0.0,
        catObj instanceof Number ? ((Number) catObj).intValue() : 0,
        payloadObj == null ? "" : payloadObj.toString());
  }

  public static TableRow toTableRow(Row row) {
    return new TableRow()
        .set("record_key", row.getString("record_key"))
        .set("event_ts_ms", row.getInt64("event_ts_ms"))
        .set("customer_id", row.getInt64("customer_id"))
        .set("item_id", row.getInt64("item_id"))
        .set("metric_value", row.getDouble("metric_value"))
        .set("category", row.getInt32("category"))
        .set("payload", row.getString("payload"));
  }

  public static Row fromTableRow(TableRow tr) {
    return createRow(
        tr.get("record_key") == null ? "" : tr.get("record_key").toString(),
        parseLong(tr.get("event_ts_ms")),
        parseLong(tr.get("customer_id")),
        parseLong(tr.get("item_id")),
        parseDouble(tr.get("metric_value")),
        (int) parseLong(tr.get("category")),
        tr.get("payload") == null ? "" : tr.get("payload").toString());
  }

  public static String toJsonLine(Row row) {
    String key = escapeJson(row.getString("record_key"));
    String payload = escapeJson(row.getString("payload"));
    return "{\"record_key\":\""
        + key
        + "\",\"event_ts_ms\":"
        + row.getInt64("event_ts_ms")
        + ",\"customer_id\":"
        + row.getInt64("customer_id")
        + ",\"item_id\":"
        + row.getInt64("item_id")
        + ",\"metric_value\":"
        + row.getDouble("metric_value")
        + ",\"category\":"
        + row.getInt32("category")
        + ",\"payload\":\""
        + payload
        + "\"}";
  }

  public static Row fromJsonOrCsv(String line) {
    if (line == null || line.isEmpty()) {
      return createRow("", 0L, 0L, 0L, 0.0, 0, "");
    }
    String trimmed = line.trim();
    if (trimmed.startsWith("{")) {
      try {
        JsonNode node = MAPPER.readTree(trimmed);
        return createRow(
            node.path("record_key").asText(""),
            node.path("event_ts_ms").asLong(0L),
            node.path("customer_id").asLong(0L),
            node.path("item_id").asLong(0L),
            node.path("metric_value").asDouble(0.0),
            node.path("category").asInt(0),
            node.path("payload").asText(""));
      } catch (Exception e) {
        return createRow("malformed", 0L, 0L, 0L, 0.0, -1, trimmed);
      }
    }
    String[] parts = trimmed.split(",", 7);
    if (parts.length >= 7) {
      return createRow(
          parts[0],
          parseLong(parts[1]),
          parseLong(parts[2]),
          parseLong(parts[3]),
          parseDouble(parts[4]),
          (int) parseLong(parts[5]),
          parts[6]);
    }
    return createRow(parts[0], 0L, 0L, 0L, 0.0, 0, trimmed);
  }

  public static byte[] toBytes(Row row) {
    return toJsonLine(row).getBytes(StandardCharsets.UTF_8);
  }

  public static Row fromBytes(byte[] bytes) {
    return fromJsonOrCsv(new String(bytes, StandardCharsets.UTF_8));
  }

  /** SplitMix64 deterministic hash for uniform bucketing, DLQ splits, and MinHash. */
  public static long splitMix64(long z) {
    z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
    z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
    return z ^ (z >>> 31);
  }

  public static long hashString(String s) {
    if (s == null) {
      return 0L;
    }
    long h = 1125899906842597L;
    for (int i = 0; i < s.length(); i++) {
      h = 31L * h + s.charAt(i);
    }
    return splitMix64(h);
  }

  /** Executes {@code rounds} chained SHA-256 digests (used by S20 compute-heavy ParDo). */
  public static String sha256Rounds(byte[] input, int rounds) {
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      byte[] buf = input;
      for (int i = 0; i < rounds; i++) {
        md.reset();
        buf = md.digest(buf);
      }
      return Base64.getEncoder().encodeToString(buf);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 unavailable", e);
    }
  }

  /** Deterministic fixed-length ASCII payload padded to exact target byte size. */
  public static String makePayload(long seed, int targetBytes) {
    if (targetBytes <= 0) {
      return "";
    }
    StringBuilder sb = new StringBuilder(targetBytes);
    long v = splitMix64(seed);
    while (sb.length() < targetBytes) {
      sb.append(Long.toHexString(v));
      v = splitMix64(v + sb.length());
    }
    return sb.substring(0, targetBytes);
  }

  private static long parseLong(Object o) {
    if (o == null) {
      return 0L;
    }
    if (o instanceof Number) {
      return ((Number) o).longValue();
    }
    try {
      return Long.parseLong(o.toString().trim());
    } catch (NumberFormatException e) {
      return 0L;
    }
  }

  private static double parseDouble(Object o) {
    if (o == null) {
      return 0.0;
    }
    if (o instanceof Number) {
      return ((Number) o).doubleValue();
    }
    try {
      return Double.parseDouble(o.toString().trim());
    } catch (NumberFormatException e) {
      return 0.0;
    }
  }

  private static String escapeJson(String s) {
    if (s == null) {
      return "";
    }
    return s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "");
  }

  /** Serializable Bloom filter accumulator for B13 Combine.globally pre-filter. */
  public static final class BloomFilter implements Serializable {
    private static final long serialVersionUID = 1L;
    private final int numBits;
    private final int numHashes;
    private final BitSet bits;

    public BloomFilter(int numBits, int numHashes) {
      this.numBits = Math.max(64, numBits);
      this.numHashes = Math.max(1, numHashes);
      this.bits = new BitSet(this.numBits);
    }

    public static BloomFilter forExpectedElements(long expectedInsertions, double fpr) {
      double clampedFpr = Math.max(1e-6, Math.min(0.5, fpr));
      int m =
          (int)
              Math.min(
                  1 << 26,
                  Math.max(
                      1024,
                      -expectedInsertions * Math.log(clampedFpr) / (Math.log(2) * Math.log(2))));
      int k =
          Math.max(
              1, (int) Math.round((m / (double) Math.max(1, expectedInsertions)) * Math.log(2)));
      return new BloomFilter(m, k);
    }

    public void add(long key) {
      long h1 = splitMix64(key);
      long h2 = splitMix64(h1 ^ 0x9e3779b97f4a7c15L);
      for (int i = 0; i < numHashes; i++) {
        int bit = (int) (Math.abs(h1 + i * h2) % numBits);
        bits.set(bit);
      }
    }

    public boolean mightContain(long key) {
      long h1 = splitMix64(key);
      long h2 = splitMix64(h1 ^ 0x9e3779b97f4a7c15L);
      for (int i = 0; i < numHashes; i++) {
        int bit = (int) (Math.abs(h1 + i * h2) % numBits);
        if (!bits.get(bit)) {
          return false;
        }
      }
      return true;
    }

    public void mergeFrom(BloomFilter other) {
      this.bits.or(other.bits);
    }

    public byte[] toByteArray() {
      byte[] raw = bits.toByteArray();
      ByteBuffer bb = ByteBuffer.allocate(8 + raw.length);
      bb.putInt(numBits);
      bb.putInt(numHashes);
      bb.put(raw);
      return bb.array();
    }

    public static BloomFilter fromByteArray(byte[] bytes) {
      ByteBuffer bb = ByteBuffer.wrap(bytes);
      int m = bb.getInt();
      int k = bb.getInt();
      byte[] raw = new byte[bb.remaining()];
      bb.get(raw);
      BloomFilter bf = new BloomFilter(m, k);
      bf.bits.or(BitSet.valueOf(raw));
      return bf;
    }
  }

  /** Distributed Bloom filter combiner for B13. */
  public static final class BloomFilterCombineFn
      extends Combine.CombineFn<Long, BloomFilter, byte[]> {
    private final int numBits;
    private final int numHashes;

    public BloomFilterCombineFn(long expectedInsertions, double fpr) {
      BloomFilter template = BloomFilter.forExpectedElements(expectedInsertions, fpr);
      this.numBits = template.numBits;
      this.numHashes = template.numHashes;
    }

    @Override
    public BloomFilter createAccumulator() {
      return new BloomFilter(numBits, numHashes);
    }

    @Override
    public BloomFilter addInput(BloomFilter acc, Long input) {
      if (input != null) {
        acc.add(input);
      }
      return acc;
    }

    @Override
    public BloomFilter mergeAccumulators(Iterable<BloomFilter> accs) {
      BloomFilter merged = createAccumulator();
      for (BloomFilter acc : accs) {
        merged.mergeFrom(acc);
      }
      return merged;
    }

    @Override
    public byte[] extractOutput(BloomFilter acc) {
      return acc.toByteArray();
    }
  }

  /** Convenience helper ensuring FieldType import stays clean if extended. */
  public static FieldType stringFieldType() {
    return FieldType.STRING;
  }
}
