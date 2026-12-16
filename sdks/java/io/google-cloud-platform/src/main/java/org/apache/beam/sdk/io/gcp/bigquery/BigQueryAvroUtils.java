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
package org.apache.beam.sdk.io.gcp.bigquery;

import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.base.Verify.verify;
import static java.time.temporal.ChronoField.HOUR_OF_DAY;
import static java.time.temporal.ChronoField.MINUTE_OF_HOUR;
import static java.time.temporal.ChronoField.NANO_OF_SECOND;
import static java.time.temporal.ChronoField.SECOND_OF_MINUTE;

import com.google.api.client.util.ArrayMap;
import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.format.DateTimeFormatterBuilder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.Schema.Field;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DatumReader;
import org.apache.avro.io.Decoder;
import org.apache.avro.util.Utf8;
import org.apache.beam.sdk.extensions.avro.io.FastGenericDatumReader;
import org.checkerframework.checker.nullness.qual.Nullable;

/** A set of utilities for working with Avro files. */
class BigQueryAvroUtils {

  private static final String VERSION_AVRO =
      Optional.ofNullable(Schema.class.getPackage())
          .map(Package::getImplementationVersion)
          .orElse("");
  private static final boolean AVRO_SUPPORTS_LOCAL_TIMESTAMP =
      !(VERSION_AVRO.startsWith("1.8") || VERSION_AVRO.startsWith("1.9"));
  private static final String TIMESTAMP_NANOS_LOGICAL_TYPE = "timestamp-nanos";
  private static final Conversions.DecimalConversion DECIMAL_CONVERSION =
      new Conversions.DecimalConversion();
  // Keep TableRow's default ArrayMap (pre-sized via ensureCapacity + O(1) add for unique schema
  // keys) up to 15 fields: avoids LinkedHashMap + Node[] + Entry allocations and hits Data.clone /
  // Data.deepCopy's dedicated ArrayMap fast path (no reflective Types.newInstance or
  // HashMap.putVal).
  private static final int LINKED_HASH_MAP_THRESHOLD = 16;
  private static final VarHandle LONG_LE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle LONG_BE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
  private static final VarHandle INT_LE =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
  // Identity-keyed weak cache: Avro GenericRecords from a given reader share the same Schema ref.
  private static final Cache<Schema, CompiledRecordConverter> RECORD_CONVERTER_CACHE =
      CacheBuilder.newBuilder().weakKeys().maximumSize(256).build();
  private static final Cache<Schema, DirectRecordPlan> DIRECT_RECORD_PLAN_CACHE =
      CacheBuilder.newBuilder().weakKeys().maximumSize(256).build();

  // org.apache.avro.LogicalType
  static class DateTimeLogicalType extends LogicalType {
    public DateTimeLogicalType() {
      super("datetime");
    }
  }

  static final DateTimeLogicalType DATETIME_LOGICAL_TYPE = new DateTimeLogicalType();

  /**
   * Defines the valid mapping between BigQuery types and native Avro types.
   *
   * @see <a href=https://cloud.google.com/bigquery/docs/exporting-data#avro_export_details>BQ avro
   *     export</a>
   * @see <a href=https://cloud.google.com/bigquery/docs/reference/storage#avro_schema_details>BQ
   *     avro storage</a>
   * @see <a href=https://cloud.google.com/bigquery/docs/loading-data-cloud-storage-avro>BQ avro
   *     load</a>
   */
  static Schema getPrimitiveType(TableFieldSchema schema, Boolean useAvroLogicalTypes) {
    String bqType = schema.getType();
    // see
    // https://googleapis.dev/java/google-api-services-bigquery/latest/com/google/api/services/bigquery/model/TableFieldSchema.html#getType--
    switch (bqType) {
      case "STRING":
        // string
        return SchemaBuilder.builder().stringType();
      case "BYTES":
        // bytes
        return SchemaBuilder.builder().bytesType();
      case "INTEGER":
      case "INT64":
        // long
        return SchemaBuilder.builder().longType();
      case "FLOAT":
      case "FLOAT64":
        // double
        return SchemaBuilder.builder().doubleType();
      case "BOOLEAN":
      case "BOOL":
        // boolean
        return SchemaBuilder.builder().booleanType();
      case "TIMESTAMP":
        if (schema.getTimestampPrecision() == null || schema.getTimestampPrecision() == 6) {
          // in Extract Jobs, it always uses the Avro logical type
          // we may have to change this if we move to EXPORT DATA
          return LogicalTypes.timestampMicros().addToSchema(SchemaBuilder.builder().longType());
        }
        return SchemaBuilder.builder()
            .longBuilder()
            .prop("logicalType", TIMESTAMP_NANOS_LOGICAL_TYPE)
            .endLong();
      case "DATE":
        if (useAvroLogicalTypes) {
          return LogicalTypes.date().addToSchema(SchemaBuilder.builder().intType());
        } else {
          return SchemaBuilder.builder().stringBuilder().prop("sqlType", bqType).endString();
        }
      case "TIME":
        if (useAvroLogicalTypes) {
          return LogicalTypes.timeMicros().addToSchema(SchemaBuilder.builder().longType());
        } else {
          return SchemaBuilder.builder().stringBuilder().prop("sqlType", bqType).endString();
        }
      case "DATETIME":
        if (useAvroLogicalTypes) {
          // BQ export uses a custom logical type
          // TODO for load/storage use
          // LogicalTypes.date().addToSchema(SchemaBuilder.builder().intType())
          return DATETIME_LOGICAL_TYPE.addToSchema(SchemaBuilder.builder().stringType());
        } else {
          return SchemaBuilder.builder().stringBuilder().prop("sqlType", bqType).endString();
        }
      case "NUMERIC":
      case "BIGNUMERIC":
        // decimal
        LogicalType logicalType;
        if (schema.getScale() != null) {
          logicalType =
              LogicalTypes.decimal(schema.getPrecision().intValue(), schema.getScale().intValue());
        } else if (schema.getPrecision() != null) {
          logicalType = LogicalTypes.decimal(schema.getPrecision().intValue());
        } else if (bqType.equals("NUMERIC")) {
          logicalType = LogicalTypes.decimal(38, 9);
        } else {
          // BIGNUMERIC
          logicalType = LogicalTypes.decimal(77, 38);
        }
        return logicalType.addToSchema(SchemaBuilder.builder().bytesType());
      case "GEOGRAPHY":
      case "JSON":
        return SchemaBuilder.builder().stringBuilder().prop("sqlType", bqType).endString();
      case "RECORD":
      case "STRUCT":
        // record
        throw new IllegalArgumentException("RECORD/STRUCT are not primitive types");
      case "RANGE": // TODO add support for range type
      default:
        throw new IllegalArgumentException("Unknown BigQuery type: " + bqType);
    }
  }

  /**
   * Formats BigQuery seconds-since-epoch into String matching JSON export. Thread-safe and
   * immutable.
   */
  private static final java.time.format.DateTimeFormatter DATE_TIME_FORMATTER =
      java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
          .withZone(java.time.ZoneOffset.UTC);

  /** Enum to define the precision of a timestamp since the epoch. */
  enum TimestampPrecision {
    MILLISECONDS,
    MICROSECONDS,
    NANOSECONDS;

    /** Converts an epoch value of this precision to an Instant. */
    java.time.Instant toInstant(long epochValue) {
      switch (this) {
        case MILLISECONDS:
          return java.time.Instant.ofEpochMilli(epochValue);
        case MICROSECONDS:
          {
            long seconds = Math.floorDiv(epochValue, 1_000_000L);
            long microsOfSecond = Math.floorMod(epochValue, 1_000_000L);
            return java.time.Instant.ofEpochSecond(seconds, microsOfSecond * 1_000L);
          }
        case NANOSECONDS:
          {
            long seconds = Math.floorDiv(epochValue, 1_000_000_000L);
            long nanosOfSecond = Math.floorMod(epochValue, 1_000_000_000L);
            return java.time.Instant.ofEpochSecond(seconds, nanosOfSecond);
          }
        default:
          throw new IllegalStateException("Unknown precision: " + this);
      }
    }
  }

  private static void put2(char[] buf, int pos, int val) {
    buf[pos] = (char) ('0' + (val / 10));
    buf[pos + 1] = (char) ('0' + (val % 10));
  }

  private static void put3(char[] buf, int pos, int val) {
    buf[pos] = (char) ('0' + (val / 100));
    int rem = val % 100;
    buf[pos + 1] = (char) ('0' + (rem / 10));
    buf[pos + 2] = (char) ('0' + (rem % 10));
  }

  private static void put4(char[] buf, int pos, int val) {
    buf[pos] = (char) ('0' + (val / 1000));
    int r1 = val % 1000;
    buf[pos + 1] = (char) ('0' + (r1 / 100));
    int r2 = r1 % 100;
    buf[pos + 2] = (char) ('0' + (r2 / 10));
    buf[pos + 3] = (char) ('0' + (r2 % 10));
  }

  /**
   * Fast civil-from-days formatting for epoch seconds + nanos in UTC (years 0001..9999), matching
   * {@code DATE_TIME_FORMATTER} + fractional precision (0, 3, 6, or 9 digits) + optional " UTC".
   */
  private static String formatEpochSecondNanos(long seconds, int nanos, boolean utcSuffix) {
    long epochDay = Math.floorDiv(seconds, 86_400L);
    int secsOfDay = (int) Math.floorMod(seconds, 86_400L);

    // Howard Hinnant's proleptic Gregorian civil-from-days algorithm.
    long z = epochDay + 719_468L;
    long era = (z >= 0 ? z : z - 146_096L) / 146_097L;
    long doe = z - era * 146_097L;
    long yoe = (doe - doe / 1460L + doe / 36524L - doe / 146_096L) / 365L;
    long y = yoe + era * 400L;
    long doy = doe - (365L * yoe + yoe / 4L - yoe / 100L);
    long mp = (5L * doy + 2L) / 153L;
    int day = (int) (doy - (153L * mp + 2L) / 5L + 1L);
    int month = (int) (mp < 10 ? mp + 3 : mp - 9);
    long year = y + (month <= 2 ? 1 : 0);

    if (year < 1L || year > 9999L) {
      java.time.Instant instant = java.time.Instant.ofEpochSecond(seconds, nanos);
      String dt = formatDatetimeSlow(instant);
      return utcSuffix ? dt + " UTC" : dt;
    }

    int hour = secsOfDay / 3600;
    int rem = secsOfDay - hour * 3600;
    int minute = rem / 60;
    int second = rem - minute * 60;

    char[] buf = new char[33];
    put4(buf, 0, (int) year);
    buf[4] = '-';
    put2(buf, 5, month);
    buf[7] = '-';
    put2(buf, 8, day);
    buf[10] = ' ';
    put2(buf, 11, hour);
    buf[13] = ':';
    put2(buf, 14, minute);
    buf[16] = ':';
    put2(buf, 17, second);
    int pos = 19;

    if (nanos != 0) {
      buf[pos++] = '.';
      if (nanos % 1_000_000 == 0) {
        put3(buf, pos, nanos / 1_000_000);
        pos += 3;
      } else if (nanos % 1_000 == 0) {
        int micros = nanos / 1_000;
        put3(buf, pos, micros / 1_000);
        put3(buf, pos + 3, micros % 1_000);
        pos += 6;
      } else {
        put3(buf, pos, nanos / 1_000_000);
        int remN = nanos % 1_000_000;
        put3(buf, pos + 3, remN / 1_000);
        put3(buf, pos + 6, remN % 1_000);
        pos += 9;
      }
    }
    if (utcSuffix) {
      buf[pos++] = ' ';
      buf[pos++] = 'U';
      buf[pos++] = 'T';
      buf[pos++] = 'C';
    }
    return new String(buf, 0, pos);
  }

  @SuppressWarnings("JavaInstantGetSecondsGetNano")
  private static String formatDatetimeSlow(java.time.Instant instant) {
    String dateTime = DATE_TIME_FORMATTER.format(instant);
    int nanos = instant.getNano();

    if (nanos == 0) {
      return dateTime;
    } else if (nanos % 1_000_000 == 0) {
      return dateTime + String.format(".%03d", nanos / 1_000_000);
    } else if (nanos % 1_000 == 0) {
      return dateTime + String.format(".%06d", nanos / 1_000);
    } else {
      return dateTime + String.format(".%09d", nanos);
    }
  }

  /**
   * Formats an Instant with minimal fractional second precision. Shows 0, 3, 6, or 9 decimal places
   * based on actual precision of the value.
   */
  @VisibleForTesting
  @SuppressWarnings("JavaInstantGetSecondsGetNano")
  static String formatDatetime(java.time.Instant instant) {
    return formatEpochSecondNanos(instant.getEpochSecond(), instant.getNano(), false);
  }

  @VisibleForTesting
  static String formatDatetime(long epochValue, TimestampPrecision precision) {
    return formatEpochWithPrecision(epochValue, precision, false);
  }

  @SuppressWarnings("JavaInstantGetSecondsGetNano")
  static String formatTimestamp(java.time.Instant instant) {
    return formatEpochSecondNanos(instant.getEpochSecond(), instant.getNano(), true);
  }

  static String formatTimestamp(long epochValue, TimestampPrecision precision) {
    return formatEpochWithPrecision(epochValue, precision, true);
  }

  private static String formatEpochWithPrecision(
      long epochValue, TimestampPrecision precision, boolean utcSuffix) {
    switch (precision) {
      case MILLISECONDS:
        {
          long seconds = Math.floorDiv(epochValue, 1_000L);
          int nanos = (int) (Math.floorMod(epochValue, 1_000L) * 1_000_000L);
          return formatEpochSecondNanos(seconds, nanos, utcSuffix);
        }
      case MICROSECONDS:
        {
          long seconds = Math.floorDiv(epochValue, 1_000_000L);
          int nanos = (int) (Math.floorMod(epochValue, 1_000_000L) * 1_000L);
          return formatEpochSecondNanos(seconds, nanos, utcSuffix);
        }
      case NANOSECONDS:
        {
          long seconds = Math.floorDiv(epochValue, 1_000_000_000L);
          int nanos = (int) Math.floorMod(epochValue, 1_000_000_000L);
          return formatEpochSecondNanos(seconds, nanos, utcSuffix);
        }
      default:
        throw new IllegalStateException("Unknown precision: " + precision);
    }
  }

  /**
   * This method formats a BigQuery DATE value into a String matching the format used by JSON
   * export. Date records are stored in "days since epoch" format, and BigQuery uses the proleptic
   * Gregorian calendar.
   */
  private static String formatDate(int date) {
    long z = (long) date + 719_468L;
    long era = (z >= 0 ? z : z - 146_096L) / 146_097L;
    long doe = z - era * 146_097L;
    long yoe = (doe - doe / 1460L + doe / 36524L - doe / 146_096L) / 365L;
    long y = yoe + era * 400L;
    long doy = doe - (365L * yoe + yoe / 4L - yoe / 100L);
    long mp = (5L * doy + 2L) / 153L;
    int day = (int) (doy - (153L * mp + 2L) / 5L + 1L);
    int month = (int) (mp < 10 ? mp + 3 : mp - 9);
    long year = y + (month <= 2 ? 1 : 0);
    if (year >= 0L && year <= 9999L) {
      char[] buf = new char[10];
      put4(buf, 0, (int) year);
      buf[4] = '-';
      put2(buf, 5, month);
      buf[7] = '-';
      put2(buf, 8, day);
      return new String(buf);
    }
    return LocalDate.ofEpochDay(date).format(java.time.format.DateTimeFormatter.ISO_LOCAL_DATE);
  }

  private static final java.time.format.DateTimeFormatter ISO_LOCAL_TIME_FORMATTER_MICROS =
      new DateTimeFormatterBuilder()
          .appendValue(HOUR_OF_DAY, 2)
          .appendLiteral(':')
          .appendValue(MINUTE_OF_HOUR, 2)
          .appendLiteral(':')
          .appendValue(SECOND_OF_MINUTE, 2)
          .appendLiteral('.')
          .appendFraction(NANO_OF_SECOND, 6, 6, false)
          .toFormatter();

  private static final java.time.format.DateTimeFormatter ISO_LOCAL_TIME_FORMATTER_MILLIS =
      new DateTimeFormatterBuilder()
          .appendValue(HOUR_OF_DAY, 2)
          .appendLiteral(':')
          .appendValue(MINUTE_OF_HOUR, 2)
          .appendLiteral(':')
          .appendValue(SECOND_OF_MINUTE, 2)
          .appendLiteral('.')
          .appendFraction(NANO_OF_SECOND, 3, 3, false)
          .toFormatter();

  private static final java.time.format.DateTimeFormatter ISO_LOCAL_TIME_FORMATTER_SECONDS =
      new DateTimeFormatterBuilder()
          .appendValue(HOUR_OF_DAY, 2)
          .appendLiteral(':')
          .appendValue(MINUTE_OF_HOUR, 2)
          .appendLiteral(':')
          .appendValue(SECOND_OF_MINUTE, 2)
          .toFormatter();

  /**
   * This method formats a BigQuery TIME value into a String matching the format used by JSON
   * export. Time records are stored in "microseconds since midnight" format.
   */
  private static String formatTime(long timeMicros) {
    java.time.format.DateTimeFormatter formatter;
    if (timeMicros % 1000000 == 0) {
      formatter = ISO_LOCAL_TIME_FORMATTER_SECONDS;
    } else if (timeMicros % 1000 == 0) {
      formatter = ISO_LOCAL_TIME_FORMATTER_MILLIS;
    } else {
      formatter = ISO_LOCAL_TIME_FORMATTER_MICROS;
    }
    return LocalTime.ofNanoOfDay(timeMicros * 1000).format(formatter);
  }

  /**
   * Direct Avro {@link DatumReader} that decodes Avro records straight into BigQuery {@link
   * TableRow} objects in a single pass, bypassing intermediate {@link GenericRecord}, {@link Utf8},
   * {@link SchemaAndRecord}, boxed primitive, and megamorphic converter overhead.
   */
  static final class AvroToTableRowDatumReader implements DatumReader<TableRow> {
    private Schema writerSchema;
    private @Nullable DirectRecordPlan plan;
    private @Nullable FastGenericDatumReader<GenericRecord> fallbackReader;
    private final ReadScratch scratch = new ReadScratch();

    AvroToTableRowDatumReader(Schema writerSchema) {
      this.writerSchema = writerSchema;
      initPlan(writerSchema);
    }

    private void initPlan(Schema schema) {
      if (schema.getType() == Schema.Type.RECORD) {
        DirectRecordPlan cached = DIRECT_RECORD_PLAN_CACHE.getIfPresent(schema);
        if (cached == null) {
          cached = DirectRecordPlan.compile(schema);
          DIRECT_RECORD_PLAN_CACHE.put(schema, cached);
        }
        this.plan = cached;
        this.fallbackReader = null;
      } else {
        this.plan = null;
        this.fallbackReader = new FastGenericDatumReader<>(schema);
      }
    }

    @Override
    public void setSchema(Schema schema) {
      if (this.writerSchema.equals(schema)) {
        return;
      }
      this.writerSchema = schema;
      this.scratch.strCaches = null;
      initPlan(schema);
    }

    @Override
    public TableRow read(@Nullable TableRow reuse, Decoder in) throws IOException {
      DirectRecordPlan p = this.plan;
      if (p != null) {
        return p.readRecord(in, scratch);
      }
      FastGenericDatumReader<GenericRecord> fb = checkNotNull(this.fallbackReader);
      GenericRecord rec = fb.read(null, in);
      return convertGenericRecordToTableRow(rec);
    }
  }

  private static String decodeUtf8Bytes(byte[] bytes, int len) {
    // JDK 17's String(byte[], int, int, UTF_8) uses the AVX2 StringCoding.hasNegatives intrinsic,
    // which beats a scalar 8-byte SWAR scan + ISO_8859_1 by 15-45% on ASCII strings.
    return len == 0 ? "" : new String(bytes, 0, len, StandardCharsets.UTF_8);
  }

  /**
   * Per-reader, per-column direct-mapped cache for short (1..32 byte) UTF-8 strings. Auto-disables
   * after every 256 misses when {@code hits < misses / 2} so high-cardinality columns (e.g. IDs)
   * pay only a single boolean check while low-cardinality columns avoid {@code String} + {@code
   * byte[]} allocations.
   */
  private static final class ShortStringCache {
    static final int MAX_LEN = 32;
    private static final int MASK = 511;
    private final byte[][] keys = new byte[MASK + 1][];
    private final String[] vals = new String[MASK + 1];
    private int hits;
    private int misses;
    boolean disabled;

    String getOrDecode(byte[] bytes, int len) {
      int h;
      if (len >= 4) {
        // Mix full first and last 4 bytes so fixed-prefix/numeric-suffix strings (e.g. cat_00..63,
        // tag_00..31) don't collapse on the middle/last byte and trigger spurious auto-disable.
        int head = (int) INT_LE.get(bytes, 0);
        int tail = (int) INT_LE.get(bytes, len - 4);
        h = head ^ (tail * 0x85EBCA6B) ^ len;
      } else {
        h =
            len * 31
                + (bytes[0] & 0xFF)
                + ((bytes[len - 1] & 0xFF) << 8)
                + ((bytes[len >>> 1] & 0xFF) << 16);
      }
      int slot = (h * 0x9E3779B9) >>> 23;
      byte[] k = keys[slot];
      if (k != null && k.length == len && Arrays.equals(k, 0, len, bytes, 0, len)) {
        hits++;
        return vals[slot];
      }
      String s = new String(bytes, 0, len, StandardCharsets.UTF_8);
      misses++;
      if ((misses & 255) == 0 && hits < (misses >>> 1)) {
        disabled = true;
        return s;
      }
      keys[slot] = Arrays.copyOf(bytes, len);
      vals[slot] = s;
      return s;
    }
  }

  private static final int MAX_SCRATCH_BYTES_CAPACITY = 1024 * 1024;
  private static final int MAX_SCRATCH_BASE64_INPUT = (MAX_SCRATCH_BYTES_CAPACITY / 4) * 3;
  private static final Base64.Encoder BASE64_ENCODER = Base64.getEncoder();
  private static final byte[] BASE64_ALPHABET =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
          .getBytes(StandardCharsets.US_ASCII);
  // 12-bit -> 2 little-endian ASCII Base64 bytes (8 KiB, fits in L1d cache).
  private static final short[] BASE64_LUT12 = new short[4096];

  static {
    for (int i = 0; i < 64; i++) {
      int lo = BASE64_ALPHABET[i] & 0xFF;
      for (int j = 0; j < 64; j++) {
        BASE64_LUT12[(i << 6) | j] = (short) (lo | ((BASE64_ALPHABET[j] & 0xFF) << 8));
      }
    }
  }

  private static final int MAX_STRING_CACHES = 64;

  private static final class ReadScratch {
    final Utf8 utf8 = new Utf8();
    @Nullable ByteBuffer bytes;
    byte @Nullable [] base64Out;
    @Nullable ShortStringCache @Nullable [] strCaches;
  }

  private static String readStringDirect(Decoder in, ReadScratch scratch, int cacheId)
      throws IOException {
    Utf8 u = in.readString(scratch.utf8);
    int len = u.getByteLength();
    if (len == 0) {
      return "";
    }
    byte[] bytes = u.getBytes();
    if (cacheId >= 0 && len <= ShortStringCache.MAX_LEN) {
      ShortStringCache[] caches = scratch.strCaches;
      if (caches == null) {
        caches = new ShortStringCache[MAX_STRING_CACHES];
        scratch.strCaches = caches;
      }
      ShortStringCache cache = caches[cacheId];
      if (cache == null) {
        cache = new ShortStringCache();
        caches[cacheId] = cache;
      }
      if (!cache.disabled) {
        return cache.getOrDecode(bytes, len);
      }
    }
    return decodeUtf8Bytes(bytes, len);
  }

  private static int encodeBase64(byte[] src, int off, int len, byte[] dst) {
    int dp = 0;
    int sp = off;
    int end = off + len;
    int end8 = end - 8;
    short[] lut = BASE64_LUT12;
    while (sp <= end8) {
      long w = (long) LONG_BE.get(src, sp);
      long o =
          (lut[(int) (w >>> 52)] & 0xFFFFL)
              | ((lut[(int) ((w >>> 40) & 0xFFF)] & 0xFFFFL) << 16)
              | ((lut[(int) ((w >>> 28) & 0xFFF)] & 0xFFFFL) << 32)
              | ((lut[(int) ((w >>> 16) & 0xFFF)] & 0xFFFFL) << 48);
      LONG_LE.set(dst, dp, o);
      sp += 6;
      dp += 8;
    }
    while (sp + 3 <= end) {
      int v = ((src[sp] & 0xFF) << 16) | ((src[sp + 1] & 0xFF) << 8) | (src[sp + 2] & 0xFF);
      INT_LE.set(dst, dp, (lut[v >>> 12] & 0xFFFF) | ((lut[v & 0xFFF] & 0xFFFF) << 16));
      sp += 3;
      dp += 4;
    }
    int rem = end - sp;
    if (rem == 1) {
      int b0 = src[sp] & 0xFF;
      dst[dp++] = BASE64_ALPHABET[b0 >>> 2];
      dst[dp++] = BASE64_ALPHABET[(b0 << 4) & 0x3F];
      dst[dp++] = '=';
      dst[dp++] = '=';
    } else if (rem == 2) {
      int v = ((src[sp] & 0xFF) << 8) | (src[sp + 1] & 0xFF);
      dst[dp++] = BASE64_ALPHABET[v >>> 10];
      dst[dp++] = BASE64_ALPHABET[(v >>> 4) & 0x3F];
      dst[dp++] = BASE64_ALPHABET[(v << 2) & 0x3F];
      dst[dp++] = '=';
    }
    return dp;
  }

  @SuppressWarnings("ByteBufferBackingArray")
  private static String readBytesBase64(Decoder in, ReadScratch scratch) throws IOException {
    ByteBuffer bb = in.readBytes(scratch.bytes);
    if (bb.capacity() <= MAX_SCRATCH_BYTES_CAPACITY) {
      scratch.bytes = bb;
    }
    int len = bb.remaining();
    if (len == 0) {
      return "";
    }
    if (bb.hasArray() && len <= MAX_SCRATCH_BASE64_INPUT) {
      int outLen = ((len + 2) / 3) * 4;
      byte[] dst = scratch.base64Out;
      if (dst == null || dst.length < outLen) {
        int newCap = dst == null ? Math.max(512, outLen) : Math.max(dst.length * 2, outLen);
        if (newCap > MAX_SCRATCH_BYTES_CAPACITY) {
          newCap = outLen;
        }
        dst = new byte[newCap];
        scratch.base64Out = dst;
      }
      int written = encodeBase64(bb.array(), bb.arrayOffset() + bb.position(), len, dst);
      return new String(dst, 0, written, StandardCharsets.ISO_8859_1);
    }
    ByteBuffer enc = BASE64_ENCODER.encode(bb);
    return new String(
        enc.array(),
        enc.arrayOffset() + enc.position(),
        enc.remaining(),
        StandardCharsets.ISO_8859_1);
  }

  private static final class DirectNodeSpec {
    static final byte OP_NULL = 0;
    static final byte OP_BOOLEAN = 1;
    static final byte OP_INT_STR = 2;
    static final byte OP_INT_DATE = 3;
    static final byte OP_INT_TIME_MILLIS = 4;
    static final byte OP_LONG_STR = 5;
    static final byte OP_LONG_TIME_MICROS = 6;
    static final byte OP_LONG_TS_MILLIS = 7;
    static final byte OP_LONG_TS_MICROS = 8;
    static final byte OP_LONG_TS_NANOS = 9;
    static final byte OP_LONG_LOCAL_TS_MILLIS = 10;
    static final byte OP_LONG_LOCAL_TS_MICROS = 11;
    static final byte OP_FLOAT = 12;
    static final byte OP_DOUBLE = 13;
    static final byte OP_STRING = 14;
    static final byte OP_ENUM = 15;
    static final byte OP_BYTES_BASE64 = 16;
    static final byte OP_BYTES_DECIMAL = 17;
    static final byte OP_FIXED_BASE64 = 18;
    static final byte OP_RECORD = 19;
    static final byte OP_ARRAY = 20;
    static final byte OP_MAP = 21;
    static final byte OP_UNION_GENERAL = 22;

    final byte op;
    final Schema schema;
    final @Nullable LogicalType logicalType;
    final @Nullable String @Nullable [] enumSymbols;
    // For OP_FIXED_BASE64: fixed byte length; for OP_STRING: per-column short-string cache slot id
    // (or -1 if uncached).
    final int fixedSize;
    final @Nullable DirectRecordPlan childRecord;
    final @Nullable DirectNodeSpec childNode;
    final @Nullable DirectNodeSpec @Nullable [] unionBranches;

    private DirectNodeSpec(
        byte op,
        Schema schema,
        @Nullable LogicalType logicalType,
        @Nullable String @Nullable [] enumSymbols,
        int fixedSize,
        @Nullable DirectRecordPlan childRecord,
        @Nullable DirectNodeSpec childNode,
        @Nullable DirectNodeSpec @Nullable [] unionBranches) {
      this.op = op;
      this.schema = schema;
      this.logicalType = logicalType;
      this.enumSymbols = enumSymbols;
      this.fixedSize = fixedSize;
      this.childRecord = childRecord;
      this.childNode = childNode;
      this.unionBranches = unionBranches;
    }

    static DirectNodeSpec compile(Schema schema, int[] nextStrCacheId) {
      Schema.Type type = schema.getType();
      LogicalType logicalType = schema.getLogicalType();
      switch (type) {
        case NULL:
          return new DirectNodeSpec(OP_NULL, schema, null, null, 0, null, null, null);
        case BOOLEAN:
          return new DirectNodeSpec(OP_BOOLEAN, schema, null, null, 0, null, null, null);
        case INT:
          if (logicalType instanceof LogicalTypes.Date) {
            return new DirectNodeSpec(OP_INT_DATE, schema, logicalType, null, 0, null, null, null);
          } else if (logicalType instanceof LogicalTypes.TimeMillis) {
            return new DirectNodeSpec(
                OP_INT_TIME_MILLIS, schema, logicalType, null, 0, null, null, null);
          }
          return new DirectNodeSpec(OP_INT_STR, schema, null, null, 0, null, null, null);
        case LONG:
          if (logicalType instanceof LogicalTypes.TimeMicros) {
            return new DirectNodeSpec(
                OP_LONG_TIME_MICROS, schema, logicalType, null, 0, null, null, null);
          } else if (logicalType instanceof LogicalTypes.TimestampMillis) {
            return new DirectNodeSpec(
                OP_LONG_TS_MILLIS, schema, logicalType, null, 0, null, null, null);
          } else if (logicalType instanceof LogicalTypes.TimestampMicros) {
            return new DirectNodeSpec(
                OP_LONG_TS_MICROS, schema, logicalType, null, 0, null, null, null);
          } else if (TIMESTAMP_NANOS_LOGICAL_TYPE.equals(schema.getProp("logicalType"))) {
            return new DirectNodeSpec(OP_LONG_TS_NANOS, schema, null, null, 0, null, null, null);
          } else if (AVRO_SUPPORTS_LOCAL_TIMESTAMP
              && logicalType instanceof LogicalTypes.LocalTimestampMillis) {
            return new DirectNodeSpec(
                OP_LONG_LOCAL_TS_MILLIS, schema, logicalType, null, 0, null, null, null);
          } else if (AVRO_SUPPORTS_LOCAL_TIMESTAMP
              && logicalType instanceof LogicalTypes.LocalTimestampMicros) {
            return new DirectNodeSpec(
                OP_LONG_LOCAL_TS_MICROS, schema, logicalType, null, 0, null, null, null);
          }
          return new DirectNodeSpec(OP_LONG_STR, schema, null, null, 0, null, null, null);
        case FLOAT:
          return new DirectNodeSpec(OP_FLOAT, schema, null, null, 0, null, null, null);
        case DOUBLE:
          return new DirectNodeSpec(OP_DOUBLE, schema, null, null, 0, null, null, null);
        case STRING:
          {
            int cid = nextStrCacheId[0] < MAX_STRING_CACHES ? nextStrCacheId[0]++ : -1;
            return new DirectNodeSpec(OP_STRING, schema, null, null, cid, null, null, null);
          }
        case ENUM:
          {
            List<String> syms = schema.getEnumSymbols();
            return new DirectNodeSpec(
                OP_ENUM, schema, null, syms.toArray(new String[0]), 0, null, null, null);
          }
        case BYTES:
          if (logicalType instanceof LogicalTypes.Decimal) {
            return new DirectNodeSpec(
                OP_BYTES_DECIMAL, schema, logicalType, null, 0, null, null, null);
          }
          return new DirectNodeSpec(OP_BYTES_BASE64, schema, null, null, 0, null, null, null);
        case FIXED:
          return new DirectNodeSpec(
              OP_FIXED_BASE64, schema, null, null, schema.getFixedSize(), null, null, null);
        case RECORD:
          return new DirectNodeSpec(
              OP_RECORD,
              schema,
              null,
              null,
              0,
              DirectRecordPlan.compile(schema, nextStrCacheId),
              null,
              null);
        case ARRAY:
          return new DirectNodeSpec(
              OP_ARRAY,
              schema,
              null,
              null,
              0,
              null,
              compile(schema.getElementType(), nextStrCacheId),
              null);
        case MAP:
          return new DirectNodeSpec(
              OP_MAP,
              schema,
              null,
              null,
              0,
              null,
              compile(schema.getValueType(), nextStrCacheId),
              null);
        case UNION:
          {
            List<Schema> types = schema.getTypes();
            DirectNodeSpec[] branches = new DirectNodeSpec[types.size()];
            for (int i = 0; i < types.size(); i++) {
              branches[i] = compile(types.get(i), nextStrCacheId);
            }
            return new DirectNodeSpec(
                OP_UNION_GENERAL, schema, null, null, 0, null, null, branches);
          }
        default:
          throw new UnsupportedOperationException("Unexpected Avro schema type: " + type);
      }
    }

    @Nullable Object readValue(Decoder in, ReadScratch scratch) throws IOException {
      switch (op) {
        case OP_NULL:
          in.readNull();
          return null;
        case OP_BOOLEAN:
          return in.readBoolean();
        case OP_INT_STR:
          return Integer.toString(in.readInt());
        case OP_INT_DATE:
          return formatDate(in.readInt());
        case OP_INT_TIME_MILLIS:
          return formatTime(in.readInt() * 1000L);
        case OP_LONG_STR:
          return Long.toString(in.readLong());
        case OP_LONG_TIME_MICROS:
          return formatTime(in.readLong());
        case OP_LONG_TS_MILLIS:
          return formatTimestamp(in.readLong(), TimestampPrecision.MILLISECONDS);
        case OP_LONG_TS_MICROS:
          return formatTimestamp(in.readLong(), TimestampPrecision.MICROSECONDS);
        case OP_LONG_TS_NANOS:
          return formatTimestamp(in.readLong(), TimestampPrecision.NANOSECONDS);
        case OP_LONG_LOCAL_TS_MILLIS:
          return formatDatetime(in.readLong(), TimestampPrecision.MILLISECONDS);
        case OP_LONG_LOCAL_TS_MICROS:
          return formatDatetime(in.readLong(), TimestampPrecision.MICROSECONDS);
        case OP_FLOAT:
          return Double.valueOf(Float.toString(in.readFloat()));
        case OP_DOUBLE:
          return in.readDouble();
        case OP_STRING:
          return readStringDirect(in, scratch, fixedSize);
        case OP_ENUM:
          return checkNotNull(enumSymbols)[in.readEnum()];
        case OP_BYTES_BASE64:
          return readBytesBase64(in, scratch);
        case OP_BYTES_DECIMAL:
          return DECIMAL_CONVERSION
              .fromBytes(in.readBytes(null), schema, checkNotNull(logicalType))
              .toString();
        case OP_FIXED_BASE64:
          {
            byte[] raw = new byte[fixedSize];
            in.readFixed(raw, 0, fixedSize);
            return Base64.getEncoder().encodeToString(raw);
          }
        case OP_RECORD:
          return checkNotNull(childRecord).readRecord(in, scratch);
        case OP_ARRAY:
          {
            DirectNodeSpec elem = checkNotNull(childNode);
            ArrayList<Object> values = new ArrayList<>();
            for (long l = in.readArrayStart(); l != 0L; l = in.arrayNext()) {
              values.ensureCapacity(values.size() + (int) l);
              for (long j = 0L; j < l; j++) {
                values.add(elem.readValue(in, scratch));
              }
            }
            return values;
          }
        case OP_MAP:
          {
            DirectNodeSpec valSpec = checkNotNull(childNode);
            ArrayList<TableRow> values = new ArrayList<>();
            for (long l = in.readMapStart(); l != 0L; l = in.mapNext()) {
              values.ensureCapacity(values.size() + (int) l);
              for (long j = 0L; j < l; j++) {
                String k = readStringDirect(in, scratch, -1);
                Object v = valSpec.readValue(in, scratch);
                TableRow mapRow = new TableRow();
                Map<String, Object> unk = mapRow.getUnknownKeys();
                if (unk instanceof ArrayMap) {
                  @SuppressWarnings("unchecked")
                  ArrayMap<String, Object> am = (ArrayMap<String, Object>) unk;
                  am.ensureCapacity(2);
                  am.add("key", k);
                  am.add("value", v);
                } else {
                  unk.put("key", k);
                  unk.put("value", v);
                }
                values.add(mapRow);
              }
            }
            return values;
          }
        case OP_UNION_GENERAL:
          {
            int idx = in.readIndex();
            DirectNodeSpec branch = checkNotNull(checkNotNull(unionBranches)[idx]);
            return branch.readValue(in, scratch);
          }
        default:
          throw new IllegalStateException("Unexpected op: " + op);
      }
    }
  }

  private static final class DirectRecordPlan {
    private static final byte NULLABLE_NONE = 0;
    private static final byte NULLABLE_NULL_FIRST = 1;
    private static final byte NULLABLE_NULL_SECOND = 2;

    final int fieldCount;
    final String[] fieldNames;
    final boolean[] isDeclaredField;
    final byte[] nullableMode;
    final byte[] fieldOps;
    final DirectNodeSpec[] fieldSpecs;

    private DirectRecordPlan(
        String[] fieldNames,
        boolean[] isDeclaredField,
        byte[] nullableMode,
        byte[] fieldOps,
        DirectNodeSpec[] fieldSpecs) {
      this.fieldCount = fieldNames.length;
      this.fieldNames = fieldNames;
      this.isDeclaredField = isDeclaredField;
      this.nullableMode = nullableMode;
      this.fieldOps = fieldOps;
      this.fieldSpecs = fieldSpecs;
    }

    static DirectRecordPlan compile(Schema schema) {
      return compile(schema, new int[1]);
    }

    static DirectRecordPlan compile(Schema schema, int[] nextStrCacheId) {
      List<Field> fields = schema.getFields();
      int n = fields.size();
      String[] names = new String[n];
      boolean[] declared = new boolean[n];
      byte[] nullModes = new byte[n];
      byte[] ops = new byte[n];
      DirectNodeSpec[] specs = new DirectNodeSpec[n];
      for (int i = 0; i < n; i++) {
        Field f = fields.get(i);
        // Intern schema field names once so downstream TableRow/JSON key caches hit by identity.
        String name = f.name().intern();
        names[i] = name;
        declared[i] = "f".equals(name);
        Schema fSchema = f.schema();
        if (fSchema.getType() == Schema.Type.UNION && fSchema.getTypes().size() == 2) {
          Schema t0 = fSchema.getTypes().get(0);
          Schema t1 = fSchema.getTypes().get(1);
          if (t0.getType() == Schema.Type.NULL && t1.getType() != Schema.Type.NULL) {
            nullModes[i] = NULLABLE_NULL_FIRST;
            specs[i] = DirectNodeSpec.compile(t1, nextStrCacheId);
            ops[i] = specs[i].op;
            continue;
          } else if (t1.getType() == Schema.Type.NULL && t0.getType() != Schema.Type.NULL) {
            nullModes[i] = NULLABLE_NULL_SECOND;
            specs[i] = DirectNodeSpec.compile(t0, nextStrCacheId);
            ops[i] = specs[i].op;
            continue;
          }
        }
        nullModes[i] = NULLABLE_NONE;
        specs[i] = DirectNodeSpec.compile(fSchema, nextStrCacheId);
        ops[i] = specs[i].op;
      }
      return new DirectRecordPlan(names, declared, nullModes, ops, specs);
    }

    TableRow readRecord(Decoder in, ReadScratch scratch) throws IOException {
      TableRow row = new TableRow();
      Map<String, Object> unknownFields;
      @Nullable ArrayMap<String, Object> arrayMap = null;
      if (fieldCount >= LINKED_HASH_MAP_THRESHOLD) {
        unknownFields = new LinkedHashMap<>((fieldCount * 4) / 3 + 1);
        row.setUnknownKeys(unknownFields);
      } else {
        unknownFields = row.getUnknownKeys();
        if (unknownFields instanceof ArrayMap) {
          @SuppressWarnings("unchecked")
          ArrayMap<String, Object> am = (ArrayMap<String, Object>) unknownFields;
          am.ensureCapacity(fieldCount);
          arrayMap = am;
        }
      }
      for (int i = 0; i < fieldCount; i++) {
        byte nm = nullableMode[i];
        if (nm == NULLABLE_NULL_FIRST) {
          if (in.readIndex() == 0) {
            continue;
          }
        } else if (nm == NULLABLE_NULL_SECOND) {
          if (in.readIndex() == 1) {
            continue;
          }
        }
        Object val;
        switch (fieldOps[i]) {
          case DirectNodeSpec.OP_STRING:
            val = readStringDirect(in, scratch, fieldSpecs[i].fixedSize);
            break;
          case DirectNodeSpec.OP_LONG_STR:
            val = Long.toString(in.readLong());
            break;
          case DirectNodeSpec.OP_DOUBLE:
            val = in.readDouble();
            break;
          case DirectNodeSpec.OP_BOOLEAN:
            val = in.readBoolean();
            break;
          case DirectNodeSpec.OP_LONG_TS_MICROS:
            val = formatTimestamp(in.readLong(), TimestampPrecision.MICROSECONDS);
            break;
          case DirectNodeSpec.OP_BYTES_BASE64:
            val = readBytesBase64(in, scratch);
            break;
          case DirectNodeSpec.OP_INT_STR:
            val = Integer.toString(in.readInt());
            break;
          case DirectNodeSpec.OP_INT_DATE:
            val = formatDate(in.readInt());
            break;
          case DirectNodeSpec.OP_RECORD:
            val = checkNotNull(fieldSpecs[i].childRecord).readRecord(in, scratch);
            break;
          default:
            val = fieldSpecs[i].readValue(in, scratch);
            break;
        }
        if (val != null) {
          if (isDeclaredField[i]) {
            row.set(fieldNames[i], val);
          } else if (arrayMap != null) {
            // Avro record field names are unique, so O(1) append avoids linear duplicate scans.
            arrayMap.add(fieldNames[i], val);
          } else {
            unknownFields.put(fieldNames[i], val);
          }
        }
      }
      return row;
    }
  }

  /**
   * Utility function to convert from an Avro {@link GenericRecord} to a BigQuery {@link TableRow}.
   *
   * <p>See <a href="https://cloud.google.com/bigquery/exporting-data-from-bigquery#config">"Avro
   * format"</a> for more information.
   *
   * @deprecated Only kept for previous TableRowParser implementation
   */
  @Deprecated
  static TableRow convertGenericRecordToTableRow(GenericRecord record, TableSchema schema) {
    return convertGenericRecordToTableRow(record);
  }

  /**
   * Utility function to convert from an Avro {@link GenericRecord} to a BigQuery {@link TableRow}.
   *
   * <p>See <a href="https://cloud.google.com/bigquery/exporting-data-from-bigquery#config">"Avro
   * format"</a> for more information.
   */
  static TableRow convertGenericRecordToTableRow(GenericRecord record) {
    Schema schema = record.getSchema();
    CompiledRecordConverter converter = RECORD_CONVERTER_CACHE.getIfPresent(schema);
    if (converter == null) {
      converter = CompiledRecordConverter.compile(schema);
      RECORD_CONVERTER_CACHE.put(schema, converter);
    }
    return converter.convert(record);
  }

  @FunctionalInterface
  private interface CellConverter {
    @Nullable Object convert(@Nullable Object value);
  }

  private static final class CompiledRecordConverter {
    private final int fieldCount;
    private final String[] fieldNames;
    private final boolean[] isDeclaredTableRowField;
    private final CellConverter[] converters;

    private CompiledRecordConverter(
        String[] fieldNames, boolean[] isDeclaredTableRowField, CellConverter[] converters) {
      this.fieldCount = fieldNames.length;
      this.fieldNames = fieldNames;
      this.isDeclaredTableRowField = isDeclaredTableRowField;
      this.converters = converters;
    }

    static CompiledRecordConverter compile(Schema schema) {
      List<Field> fields = schema.getFields();
      int n = fields.size();
      String[] names = new String[n];
      boolean[] isDeclared = new boolean[n];
      CellConverter[] convs = new CellConverter[n];
      for (int i = 0; i < n; i++) {
        Field f = fields.get(i);
        // Intern schema field names once so downstream TableRow/JSON key caches hit by identity.
        String name = f.name().intern();
        names[i] = name;
        isDeclared[i] = "f".equals(name);
        convs[i] = compileCellConverter(name, f.schema());
      }
      return new CompiledRecordConverter(names, isDeclared, convs);
    }

    TableRow convert(GenericRecord record) {
      TableRow row = new TableRow();
      Map<String, Object> unknownFields;
      @Nullable ArrayMap<String, Object> arrayMap = null;
      if (fieldCount >= LINKED_HASH_MAP_THRESHOLD) {
        unknownFields = new LinkedHashMap<>((fieldCount * 4) / 3 + 1);
        row.setUnknownKeys(unknownFields);
      } else {
        unknownFields = row.getUnknownKeys();
        if (unknownFields instanceof ArrayMap) {
          @SuppressWarnings("unchecked")
          ArrayMap<String, Object> am = (ArrayMap<String, Object>) unknownFields;
          am.ensureCapacity(fieldCount);
          arrayMap = am;
        }
      }
      for (int i = 0; i < fieldCount; i++) {
        Object convertedValue = converters[i].convert(record.get(i));
        if (convertedValue != null) {
          if (isDeclaredTableRowField[i]) {
            row.set(fieldNames[i], convertedValue);
          } else if (arrayMap != null) {
            arrayMap.add(fieldNames[i], convertedValue);
          } else {
            unknownFields.put(fieldNames[i], convertedValue);
          }
        }
      }
      return row;
    }

    private static CellConverter compileCellConverter(String name, Schema schema) {
      switch (schema.getType()) {
        case ARRAY:
          {
            CellConverter elemConv = compileRequiredConverter(name, schema.getElementType());
            return v -> {
              if (v == null) {
                return new ArrayList<>();
              }
              @SuppressWarnings("unchecked")
              List<Object> elements = (List<Object>) v;
              ArrayList<Object> values = new ArrayList<>(elements.size());
              for (int i = 0, len = elements.size(); i < len; i++) {
                values.add(elemConv.convert(elements.get(i)));
              }
              return values;
            };
          }
        case UNION:
          {
            List<Schema> unionTypes = schema.getTypes();
            if (unionTypes.size() == 2) {
              Schema t0 = unionTypes.get(0);
              Schema t1 = unionTypes.get(1);
              Schema nonNull = null;
              if (t0.getType() == Schema.Type.NULL && t1.getType() != Schema.Type.NULL) {
                nonNull = t1;
              } else if (t1.getType() == Schema.Type.NULL && t0.getType() != Schema.Type.NULL) {
                nonNull = t0;
              }
              if (nonNull != null) {
                CellConverter inner = compileRequiredConverter(name, nonNull);
                return v -> v == null ? null : inner.convert(v);
              }
            }
            return v -> convertNullableField(name, schema, v);
          }
        case MAP:
          {
            CellConverter valConv = compileRequiredConverter(name, schema.getValueType());
            return v -> {
              if (v == null) {
                return new ArrayList<>();
              }
              @SuppressWarnings("unchecked")
              Map<Object, Object> elements = (Map<Object, Object>) v;
              ArrayList<TableRow> values = new ArrayList<>(elements.size());
              for (Map.Entry<Object, Object> element : elements.entrySet()) {
                TableRow mapRow =
                    new TableRow()
                        .set("key", element.getKey())
                        .set("value", valConv.convert(element.getValue()));
                values.add(mapRow);
              }
              return values;
            };
          }
        default:
          return compileRequiredConverter(name, schema);
      }
    }

    private static CellConverter compileRequiredConverter(String name, Schema schema) {
      Schema.Type type = schema.getType();
      LogicalType logicalType = schema.getLogicalType();
      switch (type) {
        case BOOLEAN:
        case DOUBLE:
          return v -> {
            checkNotNull(v, "REQUIRED field %s should not be null", name);
            return v;
          };
        case INT:
          if (logicalType instanceof LogicalTypes.Date) {
            return v -> {
              checkNotNull(v, "REQUIRED field %s should not be null", name);
              return formatDate((Integer) v);
            };
          } else if (logicalType instanceof LogicalTypes.TimeMillis) {
            return v -> {
              checkNotNull(v, "REQUIRED field %s should not be null", name);
              return formatTime(((Integer) v) * 1000L);
            };
          } else {
            return v -> {
              checkNotNull(v, "REQUIRED field %s should not be null", name);
              return Integer.toString((Integer) v);
            };
          }
        case LONG:
          if (logicalType instanceof LogicalTypes.TimeMicros) {
            return v -> {
              checkNotNull(v, "REQUIRED field %s should not be null", name);
              return formatTime((Long) v);
            };
          } else if (logicalType instanceof LogicalTypes.TimestampMillis) {
            return v -> {
              checkNotNull(v, "REQUIRED field %s should not be null", name);
              return formatTimestamp((Long) v, TimestampPrecision.MILLISECONDS);
            };
          } else if (logicalType instanceof LogicalTypes.TimestampMicros) {
            return v -> {
              checkNotNull(v, "REQUIRED field %s should not be null", name);
              return formatTimestamp((Long) v, TimestampPrecision.MICROSECONDS);
            };
          } else if (TIMESTAMP_NANOS_LOGICAL_TYPE.equals(schema.getProp("logicalType"))) {
            return v -> {
              checkNotNull(v, "REQUIRED field %s should not be null", name);
              return formatTimestamp((Long) v, TimestampPrecision.NANOSECONDS);
            };
          } else if (AVRO_SUPPORTS_LOCAL_TIMESTAMP
              && logicalType instanceof LogicalTypes.LocalTimestampMillis) {
            return v -> {
              checkNotNull(v, "REQUIRED field %s should not be null", name);
              return formatDatetime((Long) v, TimestampPrecision.MILLISECONDS);
            };
          } else if (AVRO_SUPPORTS_LOCAL_TIMESTAMP
              && logicalType instanceof LogicalTypes.LocalTimestampMicros) {
            return v -> {
              checkNotNull(v, "REQUIRED field %s should not be null", name);
              return formatDatetime((Long) v, TimestampPrecision.MICROSECONDS);
            };
          } else {
            return v -> {
              checkNotNull(v, "REQUIRED field %s should not be null", name);
              return Long.toString((Long) v);
            };
          }
        case FLOAT:
          return v -> {
            checkNotNull(v, "REQUIRED field %s should not be null", name);
            return Double.valueOf(v.toString());
          };
        case BYTES:
          if (logicalType instanceof LogicalTypes.Decimal) {
            return v -> {
              checkNotNull(v, "REQUIRED field %s should not be null", name);
              return DECIMAL_CONVERSION.fromBytes((ByteBuffer) v, schema, logicalType).toString();
            };
          } else {
            return v -> {
              checkNotNull(v, "REQUIRED field %s should not be null", name);
              return Base64.getEncoder().encodeToString(((ByteBuffer) v).array());
            };
          }
        case STRING:
        case ENUM:
          return v -> {
            checkNotNull(v, "REQUIRED field %s should not be null", name);
            return v instanceof String ? v : v.toString();
          };
        case FIXED:
          return v -> {
            checkNotNull(v, "REQUIRED field %s should not be null", name);
            return Base64.getEncoder().encodeToString(((ByteBuffer) v).array());
          };
        case RECORD:
          {
            CompiledRecordConverter nested = CompiledRecordConverter.compile(schema);
            return v -> {
              checkNotNull(v, "REQUIRED field %s should not be null", name);
              return nested.convert((GenericRecord) v);
            };
          }
        default:
          return v -> convertRequiredField(name, schema, v);
      }
    }
  }

  private static @Nullable Object getTypedCellValue(String name, Schema schema, Object v) {
    Schema.Type type = schema.getType();
    switch (type) {
      case ARRAY:
        return convertRepeatedField(name, schema.getElementType(), v);
      case UNION:
        return convertNullableField(name, schema, v);
      case MAP:
        return convertMapField(name, schema, v);
      default:
        return convertRequiredField(name, schema, v);
    }
  }

  private static List<Object> convertRepeatedField(String name, Schema elementType, Object v) {
    // REPEATED fields are represented as Avro arrays.
    if (v == null) {
      // Handle the case of an empty repeated field.
      return new ArrayList<>();
    }
    @SuppressWarnings("unchecked")
    List<Object> elements = (List<Object>) v;
    ArrayList<Object> values = new ArrayList<>();
    for (Object element : elements) {
      values.add(convertRequiredField(name, elementType, element));
    }
    return values;
  }

  private static List<TableRow> convertMapField(String name, Schema map, Object v) {
    // Avro maps are represented as key/value RECORD.
    if (v == null) {
      // Handle the case of an empty map.
      return new ArrayList<>();
    }

    Schema type = map.getValueType();
    Map<String, Object> elements = (Map<String, Object>) v;
    ArrayList<TableRow> values = new ArrayList<>();
    for (Map.Entry<String, Object> element : elements.entrySet()) {
      TableRow row =
          new TableRow()
              .set("key", element.getKey())
              .set("value", convertRequiredField(name, type, element.getValue()));
      values.add(row);
    }
    return values;
  }

  private static Object convertRequiredField(String name, Schema schema, Object v) {
    // REQUIRED fields are represented as the corresponding Avro types. For example, a BigQuery
    // INTEGER type maps to an Avro LONG type.
    checkNotNull(v, "REQUIRED field %s should not be null", name);
    Schema.Type type = schema.getType();
    LogicalType logicalType = schema.getLogicalType();
    switch (type) {
      case BOOLEAN:
        // SQL type BOOL (BOOLEAN)
        return v;
      case INT:
        if (logicalType instanceof LogicalTypes.Date) {
          // SQL type DATE
          // ideally LocalDate but TableRowJsonCoder encodes as String
          return formatDate((Integer) v);
        } else if (logicalType instanceof LogicalTypes.TimeMillis) {
          // Write only: SQL type TIME
          // ideally LocalTime but TableRowJsonCoder encodes as String
          return formatTime(((Integer) v) * 1000L);
        } else {
          // Write only: SQL type INT64 (INT, SMALLINT, INTEGER, BIGINT, TINYINT, BYTEINT)
          // ideally Integer but keep consistency with BQ JSON export that uses String
          return ((Integer) v).toString();
        }
      case LONG:
        if (logicalType instanceof LogicalTypes.TimeMicros) {
          // SQL type TIME
          // ideally LocalTime but TableRowJsonCoder encodes as String
          return formatTime((Long) v);
        } else if (logicalType instanceof LogicalTypes.TimestampMillis) {
          // Write only: SQL type TIMESTAMP
          // ideally Instant but TableRowJsonCoder encodes as String
          return formatTimestamp((Long) v, TimestampPrecision.MILLISECONDS);
        } else if (logicalType instanceof LogicalTypes.TimestampMicros) {
          // SQL type TIMESTAMP
          // ideally Instant but TableRowJsonCoder encodes as String
          return formatTimestamp((Long) v, TimestampPrecision.MICROSECONDS);
          // TODO: Use LogicalTypes.TimestampNanos once avro version is updated.
        } else if (TIMESTAMP_NANOS_LOGICAL_TYPE.equals(schema.getProp("logicalType"))) {
          // SQL type TIMESTAMP
          // ideally Instant but TableRowJsonCoder encodes as String
          return formatTimestamp((Long) v, TimestampPrecision.NANOSECONDS);
        } else if (!(VERSION_AVRO.startsWith("1.8") || VERSION_AVRO.startsWith("1.9"))
            && logicalType instanceof LogicalTypes.LocalTimestampMillis) {
          // Write only: SQL type DATETIME
          // ideally LocalDateTime but TableRowJsonCoder encodes as String
          return formatDatetime(((Long) v), TimestampPrecision.MILLISECONDS);
        } else if (!(VERSION_AVRO.startsWith("1.8") || VERSION_AVRO.startsWith("1.9"))
            && logicalType instanceof LogicalTypes.LocalTimestampMicros) {
          // Write only: SQL type DATETIME
          // ideally LocalDateTime but TableRowJsonCoder encodes as String
          return formatDatetime((Long) v, TimestampPrecision.MICROSECONDS);
        } else {
          // SQL type INT64 (INT, SMALLINT, INTEGER, BIGINT, TINYINT, BYTEINT)
          // ideally Long if in [2^53+1, 2^53-1] but keep consistency with BQ JSON export that uses
          // String
          return ((Long) v).toString();
        }
      case FLOAT:
        // Write only: SQL type FLOAT64
        // ideally Float but TableRowJsonCoder decodes as Double
        return Double.valueOf(v.toString());
      case DOUBLE:
        // SQL type FLOAT64
        return v;
      case BYTES:
        if (logicalType instanceof LogicalTypes.Decimal) {
          // SQL tpe NUMERIC, BIGNUMERIC
          // ideally BigDecimal but TableRowJsonCoder encodes as String
          return DECIMAL_CONVERSION.fromBytes((ByteBuffer) v, schema, logicalType).toString();
        } else {
          // SQL type BYTES
          // ideally byte[] but TableRowJsonCoder encodes as String
          return Base64.getEncoder().encodeToString(((ByteBuffer) v).array());
        }
      case STRING:
        // SQL types STRING, DATETIME, GEOGRAPHY, JSON
        // when not using logical type DATE, TIME too
        return v instanceof String ? v : v.toString();
      case ENUM:
        // SQL types STRING
        return v.toString();
      case FIXED:
        // SQL type BYTES
        // ideally byte[] but TableRowJsonCoder encodes as String
        return Base64.getEncoder().encodeToString(((ByteBuffer) v).array());
      case RECORD:
        // SQL types RECORD
        return convertGenericRecordToTableRow((GenericRecord) v);
      default:
        throw new UnsupportedOperationException(
            String.format("Unexpected Avro field schema type %s for field named %s", type, name));
    }
  }

  private static @Nullable Object convertNullableField(String name, Schema union, Object v) {
    // NULLABLE fields are represented as an Avro Union of the corresponding type and "null".
    verify(
        union.getType() == Schema.Type.UNION,
        "Expected Avro schema type UNION, not %s, for BigQuery NULLABLE field %s",
        union.getType(),
        name);
    List<Schema> unionTypes = union.getTypes();
    verify(
        unionTypes.size() == 2,
        "BigQuery NULLABLE field %s should be an Avro UNION of NULL and another type, not %s",
        name,
        union);

    Schema type = union.getTypes().get(GenericData.get().resolveUnion(union, v));
    if (type.getType() == Schema.Type.NULL) {
      return null;
    } else {
      return convertRequiredField(name, type, v);
    }
  }

  private static Schema toGenericAvroSchema(
      String schemaName,
      List<TableFieldSchema> fieldSchemas,
      Boolean useAvroLogicalTypes,
      @Nullable String namespace) {

    String nextNamespace = namespace == null ? null : String.format("%s.%s", namespace, schemaName);

    List<Field> avroFields = new ArrayList<>();
    for (TableFieldSchema bigQueryField : fieldSchemas) {
      avroFields.add(convertField(bigQueryField, useAvroLogicalTypes, nextNamespace));
    }
    return Schema.createRecord(
        schemaName,
        "Translated Avro Schema for " + schemaName,
        namespace == null ? "org.apache.beam.sdk.io.gcp.bigquery" : namespace,
        false,
        avroFields);
  }

  static Schema toGenericAvroSchema(TableSchema tableSchema) {
    return toGenericAvroSchema("root", tableSchema.getFields(), true);
  }

  static Schema toGenericAvroSchema(TableSchema tableSchema, Boolean useAvroLogicalTypes) {
    return toGenericAvroSchema("root", tableSchema.getFields(), useAvroLogicalTypes);
  }

  static Schema toGenericAvroSchema(
      String schemaName, List<TableFieldSchema> fieldSchemas, Boolean useAvroLogicalTypes) {
    String namespace =
        hasNamespaceCollision(fieldSchemas) ? "org.apache.beam.sdk.io.gcp.bigquery" : null;
    return toGenericAvroSchema(schemaName, fieldSchemas, useAvroLogicalTypes, namespace);
  }

  // To maintain backwards compatibility we only disambiguate collisions in the field namespaces as
  // these never worked with this piece of code.
  private static boolean hasNamespaceCollision(List<TableFieldSchema> fieldSchemas) {
    Set<String> recordTypeFieldNames = new HashSet<>();

    List<TableFieldSchema> fieldsToCheck = new ArrayList<>();
    for (fieldsToCheck.addAll(fieldSchemas); !fieldsToCheck.isEmpty(); ) {
      TableFieldSchema field = fieldsToCheck.remove(0);
      if ("STRUCT".equals(field.getType()) || "RECORD".equals(field.getType())) {
        if (recordTypeFieldNames.contains(field.getName())) {
          return true;
        }
        recordTypeFieldNames.add(field.getName());
        fieldsToCheck.addAll(field.getFields());
      }
    }

    // No collisions present
    return false;
  }

  private static Field convertField(
      TableFieldSchema bigQueryField, Boolean useAvroLogicalTypes, @Nullable String namespace) {
    String fieldName = bigQueryField.getName();
    Schema fieldSchema;
    String bqType = bigQueryField.getType();
    if ("RECORD".equals(bqType) || "STRUCT".equals(bqType)) {
      fieldSchema =
          toGenericAvroSchema(fieldName, bigQueryField.getFields(), useAvroLogicalTypes, namespace);
    } else {
      fieldSchema = getPrimitiveType(bigQueryField, useAvroLogicalTypes);
    }

    String bqMode = bigQueryField.getMode();
    if (bqMode == null || "NULLABLE".equals(bqMode)) {
      fieldSchema = SchemaBuilder.unionOf().nullType().and().type(fieldSchema).endUnion();
    } else if ("REPEATED".equals(bqMode)) {
      fieldSchema = SchemaBuilder.array().items(fieldSchema);
    } else if (!"REQUIRED".equals(bqMode)) {
      throw new IllegalArgumentException(String.format("Unknown BigQuery Field Mode: %s", bqMode));
    }
    // The Avro Field constructor accepts a null default value, but Avro is not annotated.
    @SuppressWarnings("nullness")
    Field field =
        new Field(
            fieldName,
            fieldSchema,
            bigQueryField.getDescription(),
            (Object) null /* Cast to avoid deprecated JsonNode constructor. */);
    return field;
  }

  static TableSchema fromGenericAvroSchema(Schema schema) {
    return fromGenericAvroSchema(schema, true);
  }

  static TableSchema fromGenericAvroSchema(Schema schema, Boolean useAvroLogicalTypes) {
    verify(
        schema.getType() == Schema.Type.RECORD,
        "Expected Avro schema type RECORD, not %s",
        schema.getType());

    List<TableFieldSchema> fields =
        schema.getFields().stream()
            .map(f -> fromAvroFieldSchema(f, useAvroLogicalTypes))
            .collect(Collectors.toList());
    return new TableSchema().setFields(fields);
  }

  private static TableFieldSchema fromAvroFieldSchema(
      Schema.Field avrofield, Boolean useAvroLogicalTypes) {
    Schema fieldSchema = avrofield.schema();
    TableFieldSchema field;
    switch (fieldSchema.getType()) {
      case UNION:
        List<Schema> types = fieldSchema.getTypes();
        verify(
            types.size() == 2 && types.get(0).getType() == Schema.Type.NULL,
            "Avro union field %s should be of null and another type, not %s",
            avrofield.name(),
            fieldSchema);
        field = typedTableFieldSchema(types.get(1), useAvroLogicalTypes).setMode("NULLABLE");
        break;
      case ARRAY:
        field =
            typedTableFieldSchema(fieldSchema.getElementType(), useAvroLogicalTypes)
                .setMode("REPEATED");
        break;
      case MAP:
        TableFieldSchema key =
            new TableFieldSchema().setType("STRING").setName("key").setMode("REQUIRED");
        TableFieldSchema value =
            typedTableFieldSchema(fieldSchema.getValueType(), useAvroLogicalTypes)
                .setName("value")
                .setMode("REQUIRED");
        List<TableFieldSchema> mapTableSchema = new ArrayList<>();
        mapTableSchema.add(key);
        mapTableSchema.add(value);
        field =
            new TableFieldSchema().setType("RECORD").setFields(mapTableSchema).setMode("REPEATED");
        break;
      default:
        field = typedTableFieldSchema(fieldSchema, useAvroLogicalTypes).setMode("REQUIRED");
    }

    return field.setName(avrofield.name()).setDescription(avrofield.doc());
  }

  private static TableFieldSchema typedTableFieldSchema(Schema type, Boolean useAvroLogicalTypes) {
    TableFieldSchema fieldSchema = new TableFieldSchema();
    LogicalType logicalType = useAvroLogicalTypes ? type.getLogicalType() : null;
    String sqlType = useAvroLogicalTypes ? type.getProp("sqlType") : null;
    switch (type.getType()) {
      case INT:
        if (logicalType instanceof LogicalTypes.Date) {
          return fieldSchema.setType("DATE");
        } else if (logicalType instanceof LogicalTypes.TimeMillis) {
          return fieldSchema.setType("TIME");
        } else {
          return fieldSchema.setType("INTEGER");
        }
      case LONG:
        // TODO: Use LogicalTypes.TimestampNanos once avro version is updated.
        if (useAvroLogicalTypes
            && TIMESTAMP_NANOS_LOGICAL_TYPE.equals(type.getProp("logicalType"))) {
          return fieldSchema.setType("TIMESTAMP").setTimestampPrecision(12L);
        }
        if (logicalType instanceof LogicalTypes.TimeMicros) {
          return fieldSchema.setType("TIME");
        } else if (!(VERSION_AVRO.startsWith("1.8") || VERSION_AVRO.startsWith("1.9"))
            && (logicalType instanceof LogicalTypes.LocalTimestampMillis
                || logicalType instanceof LogicalTypes.LocalTimestampMicros)) {
          return fieldSchema.setType("DATETIME");
        } else if (logicalType instanceof LogicalTypes.TimestampMillis
            || logicalType instanceof LogicalTypes.TimestampMicros) {
          return fieldSchema.setType("TIMESTAMP");
        } else {
          return fieldSchema.setType("INTEGER");
        }
      case FLOAT:
      case DOUBLE:
        return fieldSchema.setType("FLOAT");
      case BOOLEAN:
        return fieldSchema.setType("BOOLEAN");
      case STRING:
        if ("GEOGRAPHY".equals(sqlType)) {
          return fieldSchema.setType("GEOGRAPHY");
        } else if ("JSON".equals(sqlType)) {
          return fieldSchema.setType("JSON");
        } else {
          return fieldSchema.setType("STRING");
        }
      case BYTES:
        if (logicalType instanceof LogicalTypes.Decimal) {
          LogicalTypes.Decimal decimal = (LogicalTypes.Decimal) logicalType;
          int precision = decimal.getPrecision();
          int scale = decimal.getScale();
          if (scale <= 9 && precision - scale <= 29) {
            fieldSchema.setType("NUMERIC");
            if (!(precision == 38 && scale == 9)) {
              fieldSchema.setPrecision((long) precision);
              if (scale != 0) {
                fieldSchema.setScale((long) scale);
              }
            }
          } else {
            fieldSchema.setType("BIGNUMERIC");
            if (!(precision == 77 && scale == 38)) {
              fieldSchema.setPrecision((long) precision);
              if (scale != 0) {
                fieldSchema.setScale((long) scale);
              }
            }
          }
          return fieldSchema;
        } else {
          return fieldSchema.setType("BYTES");
        }
      case ENUM:
        return fieldSchema.setType("STRING");
      case FIXED:
        return fieldSchema.setType("BYTES");
      case RECORD:
        List<TableFieldSchema> recordFields =
            type.getFields().stream()
                .map(f -> fromAvroFieldSchema(f, useAvroLogicalTypes))
                .collect(Collectors.toList());
        return new TableFieldSchema().setType("RECORD").setFields(recordFields);
      default:
        throw new IllegalArgumentException("Unknown Avro type: " + type.getType());
    }
  }
}
