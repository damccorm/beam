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

import static org.apache.beam.sdk.io.gcp.bigquery.BigQueryUtils.DATETIME_SPACE_FORMATTER;
import static org.apache.beam.sdk.io.gcp.bigquery.BigQueryUtils.TIMESTAMP_FORMATTER;

import com.google.api.client.util.ArrayMap;
import com.google.api.services.bigquery.model.TableRow;
import com.google.cloud.bigquery.storage.v1.BigDecimalByteStringEncoder;
import com.google.cloud.bigquery.storage.v1.BigQuerySchemaUtil;
import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.common.collect.ImmutableSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.apache.beam.sdk.extensions.avro.schemas.utils.AvroUtils.TypeWithNullability;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryUtils.TimestampPicos;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaConversionException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaDoesntMatchException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaInformation;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaMissingRequiredFieldException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaTooNarrowException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SingleValueConversionException;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.TypeName;
import org.apache.beam.sdk.schemas.logicaltypes.EnumerationType;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.schemas.logicaltypes.Timestamp;
import org.apache.beam.sdk.util.Preconditions;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.RowWithStorage;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Days;
import org.joda.time.ReadableInstant;

/**
 * Direct protobuf wire-format serializers for BigQuery Storage Write API that write straight into
 * {@link DirectProtoWriter}, bypassing {@code DynamicMessage} construction and intermediate {@code
 * FieldSet}/{@code ByteString} allocations.
 */
final class StorageApiDirectProtoSerializer {
  private static final long PICOSECOND_PRECISION = 12L;
  private static final long NANOS_PER_SECOND = 1_000_000_000L;
  private static final long PICOS_PER_NANO = 1000L;
  private static final String TIMESTAMP_NANOS_LOGICAL_TYPE = "timestamp-nanos";
  private static final int INITIAL_BUF_SIZE = 2048;
  private static final int MAX_RETAINED_BUF_SIZE = 1024 * 1024;
  private static final int NESTED_BUF_SIZE = 512;

  private StorageApiDirectProtoSerializer() {}

  /**
   * Internal control-flow exception signaling that a record hits a rare edge case (e.g. a nested
   * list-style {@code TableRow} inside a struct or duplicate case-colliding map keys) and should
   * fall back to the general {@code DynamicMessage} path.
   */
  static final class FallbackToDynamicMessageException extends RuntimeException {
    FallbackToDynamicMessageException() {
      super(null, null, false, false);
    }
  }

  /**
   * Reusable, growable, zero-wrapper protobuf wire-format writer backed by a single {@code byte[]}.
   * Eliminates per-row and per-nested-message {@code CodedOutputStream.newInstance(out, N)} buffer
   * allocation/zeroing and intermediate {@code flush()} copies, and uses JDK's vectorized {@code
   * String.getBytes(UTF_8)} for longer strings (with a zero-allocation ASCII fast path for short
   * strings) instead of char-by-char {@code Utf8$UnsafeProcessor.encodeUtf8}.
   */
  static final class DirectProtoWriter {
    private static final int INLINE_ASCII_MAX_LEN = 64;
    private byte[] buf;
    private int pos;

    DirectProtoWriter(int size) {
      this.buf = new byte[size];
    }

    byte[] rawBuf() {
      return buf;
    }

    int rawCount() {
      return pos;
    }

    byte[] toByteArray() {
      return Arrays.copyOf(buf, pos);
    }

    void resetAndShrinkIfOversized(int defaultSize) {
      pos = 0;
      if (buf.length > MAX_RETAINED_BUF_SIZE) {
        buf = new byte[defaultSize];
      }
    }

    private void ensureCapacity(int extra) {
      if (extra > buf.length - pos) {
        int needed = pos + extra;
        if (needed < 0) {
          throw new OutOfMemoryError("Protobuf message exceeds maximum byte[] size");
        }
        int grown = buf.length << 1;
        if (grown < 0 || grown < needed) {
          grown = needed;
        }
        buf = Arrays.copyOf(buf, grown);
      }
    }

    void writeTag(int fieldNumber, int wireType) {
      writeUInt32NoTag((fieldNumber << 3) | wireType);
    }

    void writeUInt32NoTag(int value) {
      ensureCapacity(5);
      byte[] b = buf;
      int p = pos;
      while ((value & ~0x7F) != 0) {
        b[p++] = (byte) ((value & 0x7F) | 0x80);
        value >>>= 7;
      }
      b[p++] = (byte) value;
      pos = p;
    }

    void writeUInt64NoTag(long value) {
      ensureCapacity(10);
      byte[] b = buf;
      int p = pos;
      while ((value & ~0x7FL) != 0L) {
        b[p++] = (byte) (((int) value & 0x7F) | 0x80);
        value >>>= 7;
      }
      b[p++] = (byte) value;
      pos = p;
    }

    static int computeUInt64SizeNoTag(long value) {
      if ((value & (~0L << 7)) == 0L) {
        return 1;
      }
      if (value < 0L) {
        return 10;
      }
      int n = 2;
      if ((value & (~0L << 35)) != 0L) {
        n += 4;
        value >>>= 28;
      }
      if ((value & (~0L << 21)) != 0L) {
        n += 2;
        value >>>= 14;
      }
      if ((value & (~0L << 14)) != 0L) {
        n += 1;
      }
      return n;
    }

    void writeInt32(int fieldNumber, int value) {
      writeTag(fieldNumber, 0);
      if (value >= 0) {
        writeUInt32NoTag(value);
      } else {
        // Protobuf encodes negative int32 as a 10-byte sign-extended varint.
        writeUInt64NoTag(value);
      }
    }

    void writeInt64(int fieldNumber, long value) {
      writeTag(fieldNumber, 0);
      writeUInt64NoTag(value);
    }

    void writeBool(int fieldNumber, boolean value) {
      writeTag(fieldNumber, 0);
      ensureCapacity(1);
      buf[pos++] = (byte) (value ? 1 : 0);
    }

    void writeDouble(int fieldNumber, double value) {
      writeTag(fieldNumber, 1);
      long bits = Double.doubleToRawLongBits(value);
      ensureCapacity(8);
      byte[] b = buf;
      int p = pos;
      b[p] = (byte) bits;
      b[p + 1] = (byte) (bits >>> 8);
      b[p + 2] = (byte) (bits >>> 16);
      b[p + 3] = (byte) (bits >>> 24);
      b[p + 4] = (byte) (bits >>> 32);
      b[p + 5] = (byte) (bits >>> 40);
      b[p + 6] = (byte) (bits >>> 48);
      b[p + 7] = (byte) (bits >>> 56);
      pos = p + 8;
    }

    void writeByteArray(int fieldNumber, byte[] value) {
      writeByteArray(fieldNumber, value, 0, value.length);
    }

    void writeByteArray(int fieldNumber, byte[] value, int offset, int length) {
      writeTag(fieldNumber, 2);
      writeUInt32NoTag(length);
      if (length > 0) {
        ensureCapacity(length);
        System.arraycopy(value, offset, buf, pos, length);
        pos += length;
      }
    }

    void writeBytes(int fieldNumber, ByteString value) {
      int len = value.size();
      writeTag(fieldNumber, 2);
      writeUInt32NoTag(len);
      if (len > 0) {
        ensureCapacity(len);
        value.copyTo(buf, pos);
        pos += len;
      }
    }

    void writeString(int fieldNumber, String value) {
      writeTag(fieldNumber, 2);
      int len = value.length();
      if (len == 0) {
        ensureCapacity(1);
        buf[pos++] = 0;
        return;
      }
      if (len <= INLINE_ASCII_MAX_LEN) {
        ensureCapacity(1 + len);
        byte[] b = buf;
        int start = pos;
        int p = start + 1;
        boolean ascii = true;
        for (int i = 0; i < len; i++) {
          char c = value.charAt(i);
          if (c >= 0x80) {
            ascii = false;
            break;
          }
          b[p++] = (byte) c;
        }
        if (ascii) {
          b[start] = (byte) len;
          pos = p;
          return;
        }
      }
      // Matches CodedOutputStream's fallback behavior for non-ASCII & unpaired surrogates and
      // leverages JDK's vectorized Latin1/ASCII encoding intrinsic for longer strings.
      byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
      int utf8Len = utf8.length;
      writeUInt32NoTag(utf8Len);
      ensureCapacity(utf8Len);
      System.arraycopy(utf8, 0, buf, pos, utf8Len);
      pos += utf8Len;
    }
  }

  static final class BufferStack {
    private DirectProtoWriter[] bufs = new DirectProtoWriter[8];

    DirectProtoWriter acquire(int depth) {
      if (depth >= bufs.length) {
        DirectProtoWriter[] bigger = new DirectProtoWriter[depth + 4];
        System.arraycopy(bufs, 0, bigger, 0, bufs.length);
        bufs = bigger;
      }
      DirectProtoWriter out = bufs[depth];
      if (out == null) {
        out = new DirectProtoWriter(depth == 0 ? INITIAL_BUF_SIZE : NESTED_BUF_SIZE);
        bufs[depth] = out;
      } else {
        out.resetAndShrinkIfOversized(depth == 0 ? INITIAL_BUF_SIZE : NESTED_BUF_SIZE);
      }
      return out;
    }
  }

  private static final ThreadLocal<BufferStack> BUFFER_STACK =
      ThreadLocal.withInitial(BufferStack::new);

  /**
   * Fast ASCII parser for standard UTC BigQuery / ISO-8601 timestamps such as {@code "2026-12-10
   * 12:34:56.123456 UTC"} or {@code "2026-12-10T12:34:56.123456Z"}. Returns {@code Long.MIN_VALUE}
   * if the string is not in the fast-path UTC format (caller falls back to {@code
   * TIMESTAMP_FORMATTER}).
   */
  static long tryParseUtcTimestampMicros(String s) {
    int len = s.length();
    // Minimum: "YYYY-MM-DDTHH:MM:SSZ" (20 chars)
    if (len < 20 || len > 33) {
      return Long.MIN_VALUE;
    }
    if (s.charAt(4) != '-' || s.charAt(7) != '-' || s.charAt(13) != ':' || s.charAt(16) != ':') {
      return Long.MIN_VALUE;
    }
    char sep = s.charAt(10);
    if (sep != ' ' && sep != 'T') {
      return Long.MIN_VALUE;
    }

    int endTime;
    if (s.charAt(len - 1) == 'Z') {
      endTime = len - 1;
    } else if (len >= 23
        && s.charAt(len - 4) == ' '
        && s.charAt(len - 3) == 'U'
        && s.charAt(len - 2) == 'T'
        && s.charAt(len - 1) == 'C') {
      endTime = len - 4;
    } else {
      return Long.MIN_VALUE;
    }

    int year = parse4Digits(s, 0);
    int month = parse2Digits(s, 5);
    int day = parse2Digits(s, 8);
    int hour = parse2Digits(s, 11);
    int minute = parse2Digits(s, 14);
    int second = parse2Digits(s, 17);
    if (year < 1970
        || month < 1
        || month > 12
        || day < 1
        || day > maxDaysInMonth(year, month)
        || hour < 0
        || hour > 23
        || minute < 0
        || minute > 59
        || second < 0
        || second > 59) {
      return Long.MIN_VALUE;
    }

    int micros = 0;
    if (endTime > 19) {
      if (s.charAt(19) != '.') {
        return Long.MIN_VALUE;
      }
      int fracDigits = endTime - 20;
      if (fracDigits < 1 || fracDigits > 9) {
        return Long.MIN_VALUE;
      }
      int scale = 100_000;
      for (int i = 20; i < endTime; i++) {
        int d = s.charAt(i) - '0';
        if (d < 0 || d > 9) {
          return Long.MIN_VALUE;
        }
        if (scale > 0) {
          micros += d * scale;
          scale /= 10;
        }
      }
    }

    // Howard Hinnant's proleptic Gregorian days-from-civil algorithm.
    long yr = month <= 2 ? (long) year - 1L : year;
    long era = (yr >= 0L ? yr : yr - 399L) / 400L;
    long yoe = yr - era * 400L;
    long doy = (153L * (month + (month > 2 ? -3 : 9)) + 2L) / 5L + day - 1L;
    long doe = yoe * 365L + yoe / 4L - yoe / 100L + doy;
    long epochDay = era * 146_097L + doe - 719_468L;
    long epochSecond = epochDay * 86_400L + hour * 3600L + minute * 60L + second;
    return epochSecond * 1_000_000L + micros;
  }

  private static int parse2Digits(String s, int off) {
    int d0 = s.charAt(off) - '0';
    int d1 = s.charAt(off + 1) - '0';
    if ((d0 | d1) < 0 || d0 > 9 || d1 > 9) {
      return -1;
    }
    return d0 * 10 + d1;
  }

  private static int parse4Digits(String s, int off) {
    int d0 = s.charAt(off) - '0';
    int d1 = s.charAt(off + 1) - '0';
    int d2 = s.charAt(off + 2) - '0';
    int d3 = s.charAt(off + 3) - '0';
    if ((d0 | d1 | d2 | d3) < 0 || d0 > 9 || d1 > 9 || d2 > 9 || d3 > 9) {
      return -1;
    }
    return d0 * 1000 + d1 * 100 + d2 * 10 + d3;
  }

  private static int maxDaysInMonth(int year, int month) {
    switch (month) {
      case 2:
        return ((year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)) ? 29 : 28;
      case 4:
      case 6:
      case 9:
      case 11:
        return 30;
      default:
        return 31;
    }
  }

  static long parseTimestampMicros(String s) {
    long fast = tryParseUtcTimestampMicros(s);
    if (fast != Long.MIN_VALUE) {
      return fast;
    }
    try {
      Instant timestamp = Instant.from(TIMESTAMP_FORMATTER.parse(s));
      return timestamp.getEpochSecond() * 1_000_000L + timestamp.getNano() / 1000;
    } catch (DateTimeException e) {
      try {
        Instant timestamp = Instant.from(TIMESTAMP_FORMATTER.withZone(ZoneOffset.UTC).parse(s));
        return timestamp.getEpochSecond() * 1_000_000L + timestamp.getNano() / 1000;
      } catch (DateTimeParseException err) {
        Instant timestamp = Instant.ofEpochMilli(Long.parseLong(s));
        return timestamp.getEpochSecond() * 1_000_000L + timestamp.getNano() / 1000;
      }
    }
  }

  private static void writeTimestampPicos(
      DirectProtoWriter cos, int fieldNumber, long seconds, long picoseconds) {
    int size =
        2
            + DirectProtoWriter.computeUInt64SizeNoTag(seconds)
            + DirectProtoWriter.computeUInt64SizeNoTag(picoseconds);
    cos.writeTag(fieldNumber, com.google.protobuf.WireFormat.WIRETYPE_LENGTH_DELIMITED);
    cos.writeUInt32NoTag(size);
    cos.writeInt64(1, seconds);
    cos.writeInt64(2, picoseconds);
  }

  // =========================================================================
  // 1. Compiled TableRow -> Proto bytes serializer
  // =========================================================================

  static final class CompiledTableRowSerializer {
    private final String fullName;
    private final Map<String, CompiledTableRowField> fieldsByLowerName;
    // Positional hint array seeded in schema order and updated on exact-name misses via benign
    // atomic reference stores (CompiledTableRowField is immutable and always verified by
    // lowerName).
    private final CompiledTableRowField[] fieldsByPosition;
    private final int largeFieldWords;
    private final int requiredFieldCount;
    private final long expectedRequiredMask;
    private final String[] requiredFieldLowerNames;
    private final ImmutableSet<String> requiredFieldSet;
    private final boolean ignoreUnknownValues;
    private final boolean allowMissingRequiredFields;
    private final int cdcChangeTypeFieldNumber;
    private final int cdcChangeSqnFieldNumber;

    private static final class CompiledTableRowField {
      final int fieldIndex;
      final int fieldNumber;
      final String lowerName;
      final String fullName;
      final TableFieldSchema.Type bqType;
      final long timestampPrecision;
      final boolean isRepeated;
      final boolean isOptional;
      final boolean isRequired;
      final int requiredBitIndex; // -1 if not required or >= 64 required fields
      final @Nullable CompiledTableRowSerializer nestedSerializer;

      CompiledTableRowField(
          int fieldIndex,
          int fieldNumber,
          String lowerName,
          String fullName,
          TableFieldSchema.Type bqType,
          long timestampPrecision,
          boolean isRepeated,
          boolean isOptional,
          boolean isRequired,
          int requiredBitIndex,
          @Nullable CompiledTableRowSerializer nestedSerializer) {
        this.fieldIndex = fieldIndex;
        this.fieldNumber = fieldNumber;
        this.lowerName = lowerName;
        this.fullName = fullName;
        this.bqType = bqType;
        this.timestampPrecision = timestampPrecision;
        this.isRepeated = isRepeated;
        this.isOptional = isOptional;
        this.isRequired = isRequired;
        this.requiredBitIndex = requiredBitIndex;
        this.nestedSerializer = nestedSerializer;
      }
    }

    static CompiledTableRowSerializer compile(
        SchemaInformation schemaInformation,
        Descriptor descriptor,
        boolean ignoreUnknownValues,
        boolean allowMissingRequiredFields) {
      Map<String, CompiledTableRowField> byName = new HashMap<>();
      List<CompiledTableRowField> orderedFields = new ArrayList<>();
      Set<String> reqSet = new HashSet<>();
      int reqIdx = 0;
      int fieldIdx = 0;

      for (SchemaInformation sub : schemaInformation.getSubFields()) {
        // Intern schema field names so lowerName.equals(rawKey) hits String's `==` fast path when
        // TableRow keys are interned (e.g. BigQueryAvroUtils, Jackson, or string literals).
        String lower = sub.getName().toLowerCase(Locale.ROOT).intern();
        String protoName =
            BigQuerySchemaUtil.isProtoCompatible(lower)
                ? lower
                : BigQuerySchemaUtil.generatePlaceholderFieldName(lower);
        @Nullable FieldDescriptor fd = descriptor.findFieldByName(protoName);
        if (fd == null) {
          continue;
        }
        boolean isRequired = !sub.isNullable() && !sub.isRepeated();
        int bitIdx = -1;
        if (isRequired) {
          reqSet.add(lower);
          if (reqIdx < 64) {
            bitIdx = reqIdx;
          }
          reqIdx++;
        }
        CompiledTableRowSerializer nested = null;
        if (sub.getType() == TableFieldSchema.Type.STRUCT) {
          nested =
              compile(sub, fd.getMessageType(), ignoreUnknownValues, allowMissingRequiredFields);
        }
        CompiledTableRowField cf =
            new CompiledTableRowField(
                fieldIdx++,
                fd.getNumber(),
                lower,
                sub.getFullName(),
                sub.getType(),
                sub.getTimestampPrecision(),
                fd.isRepeated(),
                fd.isOptional(),
                isRequired,
                bitIdx,
                nested);
        byName.put(lower, cf);
        orderedFields.add(cf);
      }

      long expectedMask = reqIdx <= 64 ? (reqIdx == 64 ? -1L : ((1L << reqIdx) - 1L)) : 0L;
      String[] reqNames = new String[Math.min(reqIdx, 64)];
      if (reqIdx <= 64) {
        for (CompiledTableRowField cf : byName.values()) {
          if (cf.requiredBitIndex >= 0) {
            reqNames[cf.requiredBitIndex] = cf.lowerName;
          }
        }
      }

      @Nullable FieldDescriptor cdcTypeFd =
          descriptor.findFieldByName(StorageApiCDC.CHANGE_TYPE_COLUMN);
      @Nullable FieldDescriptor cdcSqnFd =
          descriptor.findFieldByName(StorageApiCDC.CHANGE_SQN_COLUMN);

      return new CompiledTableRowSerializer(
          schemaInformation.getFullName(),
          byName,
          orderedFields.toArray(new CompiledTableRowField[0]),
          fieldIdx > 64 ? ((fieldIdx - 64 + 63) >>> 6) : 0,
          reqIdx,
          expectedMask,
          reqNames,
          ImmutableSet.copyOf(reqSet),
          ignoreUnknownValues,
          allowMissingRequiredFields,
          cdcTypeFd != null ? cdcTypeFd.getNumber() : -1,
          cdcSqnFd != null ? cdcSqnFd.getNumber() : -1);
    }

    private CompiledTableRowSerializer(
        String fullName,
        Map<String, CompiledTableRowField> fieldsByLowerName,
        CompiledTableRowField[] fieldsByPosition,
        int largeFieldWords,
        int requiredFieldCount,
        long expectedRequiredMask,
        String[] requiredFieldLowerNames,
        ImmutableSet<String> requiredFieldSet,
        boolean ignoreUnknownValues,
        boolean allowMissingRequiredFields,
        int cdcChangeTypeFieldNumber,
        int cdcChangeSqnFieldNumber) {
      this.fullName = fullName;
      this.fieldsByLowerName = fieldsByLowerName;
      this.fieldsByPosition = fieldsByPosition;
      this.largeFieldWords = largeFieldWords;
      this.requiredFieldCount = requiredFieldCount;
      this.expectedRequiredMask = expectedRequiredMask;
      this.requiredFieldLowerNames = requiredFieldLowerNames;
      this.requiredFieldSet = requiredFieldSet;
      this.ignoreUnknownValues = ignoreUnknownValues;
      this.allowMissingRequiredFields = allowMissingRequiredFields;
      this.cdcChangeTypeFieldNumber = cdcChangeTypeFieldNumber;
      this.cdcChangeSqnFieldNumber = cdcChangeSqnFieldNumber;
    }

    byte[] serialize(
        TableRow tableRow, @Nullable String changeType, @Nullable String changeSequenceNum)
        throws SchemaConversionException, IOException {
      BufferStack stack = BUFFER_STACK.get();
      DirectProtoWriter cos = stack.acquire(0);
      writeMap(tableRow, cos, stack, 0, changeType, changeSequenceNum);
      return cos.toByteArray();
    }

    private void writeMap(
        AbstractMap<String, Object> map,
        DirectProtoWriter cos,
        BufferStack stack,
        int depth,
        @Nullable String changeType,
        @Nullable String changeSequenceNum)
        throws SchemaConversionException, IOException {
      long seenFieldMask = 0L;
      long @Nullable [] seenFieldsLarge = null;
      long seenRequiredMask = 0L;
      @Nullable Set<String> requiredRemainingLarge = null;
      if (!allowMissingRequiredFields && requiredFieldCount > 64) {
        requiredRemainingLarge = new HashSet<>(requiredFieldSet);
      }

      Map<String, Object> sourceMap;
      if (map instanceof TableRow && ((TableRow) map).getF() == null) {
        sourceMap = ((TableRow) map).getUnknownKeys();
      } else {
        sourceMap = map;
      }

      if (sourceMap instanceof ArrayMap) {
        @SuppressWarnings("unchecked")
        ArrayMap<String, Object> am = (ArrayMap<String, Object>) sourceMap;
        for (int i = 0, sz = am.size(); i < sz; i++) {
          CompiledTableRowField field = resolveMapEntryField(i, am.getKey(i), am.getValue(i));
          if (field == null) {
            continue;
          }
          if (field.fieldIndex < 64) {
            long bit = 1L << field.fieldIndex;
            if ((seenFieldMask & bit) != 0L) {
              throw new FallbackToDynamicMessageException();
            }
            seenFieldMask |= bit;
          } else {
            if (seenFieldsLarge == null) {
              seenFieldsLarge = new long[largeFieldWords];
            }
            int word = (field.fieldIndex - 64) >>> 6;
            long bit = 1L << (field.fieldIndex & 63);
            if ((seenFieldsLarge[word] & bit) != 0L) {
              throw new FallbackToDynamicMessageException();
            }
            seenFieldsLarge[word] |= bit;
          }
          seenRequiredMask =
              writeResolvedMapEntry(
                  field,
                  am.getValue(i),
                  cos,
                  stack,
                  depth,
                  seenRequiredMask,
                  requiredRemainingLarge);
        }
      } else {
        int slot = 0;
        for (Map.Entry<String, Object> entry : sourceMap.entrySet()) {
          CompiledTableRowField field =
              resolveMapEntryField(slot++, entry.getKey(), entry.getValue());
          if (field == null) {
            continue;
          }
          if (field.fieldIndex < 64) {
            long bit = 1L << field.fieldIndex;
            if ((seenFieldMask & bit) != 0L) {
              throw new FallbackToDynamicMessageException();
            }
            seenFieldMask |= bit;
          } else {
            if (seenFieldsLarge == null) {
              seenFieldsLarge = new long[largeFieldWords];
            }
            int word = (field.fieldIndex - 64) >>> 6;
            long bit = 1L << (field.fieldIndex & 63);
            if ((seenFieldsLarge[word] & bit) != 0L) {
              throw new FallbackToDynamicMessageException();
            }
            seenFieldsLarge[word] |= bit;
          }
          seenRequiredMask =
              writeResolvedMapEntry(
                  field,
                  entry.getValue(),
                  cos,
                  stack,
                  depth,
                  seenRequiredMask,
                  requiredRemainingLarge);
        }
      }

      if (changeType != null) {
        Preconditions.checkStateNotNull(
            cdcChangeTypeFieldNumber > 0 ? cdcChangeTypeFieldNumber : null);
        Preconditions.checkStateNotNull(
            cdcChangeSqnFieldNumber > 0 ? cdcChangeSqnFieldNumber : null);
        cos.writeString(cdcChangeTypeFieldNumber, changeType);
        cos.writeString(
            cdcChangeSqnFieldNumber, Preconditions.checkStateNotNull(changeSequenceNum));
      }

      if (!allowMissingRequiredFields && requiredFieldCount > 0) {
        if (requiredFieldCount <= 64) {
          long missingMask = expectedRequiredMask & ~seenRequiredMask;
          if (missingMask != 0L) {
            Set<String> missingFields = new HashSet<>();
            for (int i = 0; i < requiredFieldLowerNames.length; i++) {
              if ((missingMask & (1L << i)) != 0L) {
                String k = requiredFieldLowerNames[i];
                missingFields.add(fullName.isEmpty() ? k : fullName + "." + k);
              }
            }
            throw new SchemaMissingRequiredFieldException(missingFields);
          }
        } else if (requiredRemainingLarge != null && !requiredRemainingLarge.isEmpty()) {
          Set<String> missingFields = new HashSet<>(requiredRemainingLarge.size());
          for (String k : requiredRemainingLarge) {
            missingFields.add(fullName.isEmpty() ? k : fullName + "." + k);
          }
          throw new SchemaMissingRequiredFieldException(missingFields);
        }
      }
    }

    private @Nullable CompiledTableRowField resolveMapEntryField(
        int slot, String rawKey, @Nullable Object rawVal) throws SchemaConversionException {
      @Nullable CompiledTableRowField field = null;
      CompiledTableRowField[] pos = this.fieldsByPosition;
      if (slot < pos.length) {
        CompiledTableRowField hint = pos[slot];
        if (hint != null && hint.lowerName.equals(rawKey)) {
          field = hint;
        }
      }
      if (field == null) {
        field = fieldsByLowerName.get(rawKey);
        if (field != null && slot < pos.length) {
          pos[slot] = field;
        }
      }
      if (field == null) {
        String lowerKey = rawKey.toLowerCase(Locale.ROOT);
        field = fieldsByLowerName.get(lowerKey);
        if (field == null) {
          if (ignoreUnknownValues) {
            return null;
          }
          boolean isRepeated = rawVal instanceof List;
          boolean isStruct = isStructValue(rawVal);
          String fieldName = fullName.isEmpty() ? lowerKey : fullName + "." + lowerKey;
          throw new SchemaTooNarrowException(
              fieldName,
              "TableRow contained unexpected field with name "
                  + rawKey
                  + " not found in schema for "
                  + fullName,
              isRepeated,
              isStruct);
        }
      }
      return field;
    }

    private long writeResolvedMapEntry(
        CompiledTableRowField field,
        @Nullable Object rawVal,
        DirectProtoWriter cos,
        BufferStack stack,
        int depth,
        long seenRequiredMask,
        @Nullable Set<String> requiredRemainingLarge)
        throws SchemaConversionException {
      if (!allowMissingRequiredFields && field.isRequired) {
        if (requiredRemainingLarge != null) {
          requiredRemainingLarge.remove(field.lowerName);
        } else if (field.requiredBitIndex >= 0) {
          seenRequiredMask |= (1L << field.requiredBitIndex);
        }
      }

      try {
        writeField(field, rawVal, cos, stack, depth);
      } catch (FallbackToDynamicMessageException fallback) {
        throw fallback;
      } catch (Exception e) {
        throw new SchemaDoesntMatchException(
            "Problem converting field " + field.fullName + " expected type: " + field.bqType, e);
      }
      return seenRequiredMask;
    }

    private static boolean isStructValue(@Nullable Object o) {
      if (o instanceof AbstractMap) {
        return true;
      }
      if (o instanceof List) {
        List<?> list = (List<?>) o;
        return !list.isEmpty() && list.get(0) instanceof AbstractMap;
      }
      return false;
    }

    private void writeField(
        CompiledTableRowField field,
        @Nullable Object bqValue,
        DirectProtoWriter cos,
        BufferStack stack,
        int depth)
        throws SchemaConversionException, IOException {
      if (bqValue == null) {
        if (field.isOptional || allowMissingRequiredFields || field.isRepeated) {
          return;
        }
        throw new SchemaMissingRequiredFieldException(ImmutableSet.of(field.fullName));
      }
      if (field.isRepeated) {
        @SuppressWarnings("unchecked")
        List<@Nullable Object> listValue = (List<@Nullable Object>) bqValue;
        for (int i = 0, n = listValue.size(); i < n; i++) {
          @Nullable Object elem = listValue.get(i);
          if (elem != null) {
            writeSingularField(field, elem, cos, stack, depth);
          }
        }
      } else {
        writeSingularField(field, bqValue, cos, stack, depth);
      }
    }

    @SuppressWarnings("unchecked")
    private void writeSingularField(
        CompiledTableRowField field,
        Object value,
        DirectProtoWriter cos,
        BufferStack stack,
        int depth)
        throws SchemaConversionException, IOException {
      int fieldNum = field.fieldNumber;
      switch (field.bqType) {
        case STRING:
        case JSON:
        case GEOGRAPHY:
          cos.writeString(fieldNum, value instanceof String ? (String) value : value.toString());
          return;
        case INT64:
          {
            long v;
            if (value instanceof Long) {
              v = (Long) value;
            } else if (value instanceof Integer) {
              v = ((Integer) value).longValue();
            } else if (value instanceof String) {
              try {
                v = Long.parseLong((String) value);
              } catch (NumberFormatException e) {
                throw new SingleValueConversionException(
                    value, TableFieldSchema.Type.INT64, field.fullName, e);
              }
            } else if (value instanceof BigDecimal) {
              try {
                v = ((BigDecimal) value).longValueExact();
              } catch (ArithmeticException e) {
                throw new SingleValueConversionException(
                    value, TableFieldSchema.Type.INT64, field.fullName, e);
              }
            } else if (value instanceof BigInteger) {
              try {
                v = ((BigInteger) value).longValueExact();
              } catch (ArithmeticException e) {
                throw new SingleValueConversionException(
                    value, TableFieldSchema.Type.INT64, field.fullName, e);
              }
            } else {
              throw unexpectedValue(field, value);
            }
            cos.writeInt64(fieldNum, v);
            return;
          }
        case DOUBLE:
          {
            double v;
            if (value instanceof Double) {
              v = (Double) value;
            } else if (value instanceof Number) {
              v = ((Number) value).doubleValue();
            } else if (value instanceof String) {
              v = Double.parseDouble((String) value);
            } else {
              throw unexpectedValue(field, value);
            }
            cos.writeDouble(fieldNum, v);
            return;
          }
        case BOOL:
          {
            boolean v;
            if (value instanceof Boolean) {
              v = (Boolean) value;
            } else if (value instanceof String) {
              v = Boolean.parseBoolean((String) value);
            } else {
              throw unexpectedValue(field, value);
            }
            cos.writeBool(fieldNum, v);
            return;
          }
        case BYTES:
          if (value instanceof byte[]) {
            cos.writeByteArray(fieldNum, (byte[]) value);
          } else if (value instanceof String) {
            cos.writeByteArray(fieldNum, Base64.getDecoder().decode((String) value));
          } else if (value instanceof ByteString) {
            cos.writeBytes(fieldNum, (ByteString) value);
          } else {
            throw unexpectedValue(field, value);
          }
          return;
        case TIMESTAMP:
          if (field.timestampPrecision == PICOSECOND_PRECISION) {
            long seconds;
            long picoseconds;
            if (value instanceof String) {
              TimestampPicos parsed = TimestampPicos.fromString((String) value);
              seconds = parsed.seconds;
              picoseconds = parsed.picoseconds;
            } else if (value instanceof Instant) {
              Instant ts = (Instant) value;
              seconds = ts.getEpochSecond();
              picoseconds = ts.getNano() * 1000L;
            } else if (value instanceof org.joda.time.Instant) {
              Instant ts = Instant.ofEpochMilli(((org.joda.time.Instant) value).getMillis());
              seconds = ts.getEpochSecond();
              picoseconds = ts.getNano() * 1000L;
            } else {
              throw new IllegalArgumentException(
                  "Unsupported timestamp value type: " + value.getClass().getName());
            }
            writeTimestampPicos(cos, fieldNum, seconds, picoseconds);
            return;
          }
          {
            long micros;
            if (value instanceof String) {
              micros = parseTimestampMicros((String) value);
            } else if (value instanceof Long) {
              micros = (Long) value;
            } else if (value instanceof Integer) {
              micros = ((Integer) value).longValue();
            } else if (value instanceof Instant) {
              Instant ts = (Instant) value;
              micros = ts.getEpochSecond() * 1_000_000L + ts.getNano() / 1000;
            } else if (value instanceof org.joda.time.Instant) {
              micros = ((org.joda.time.Instant) value).getMillis() * 1000L;
            } else if (value instanceof Double || value instanceof Float) {
              micros =
                  BigDecimal.valueOf(((Number) value).doubleValue())
                      .scaleByPowerOfTen(6)
                      .setScale(0, RoundingMode.HALF_UP)
                      .longValue();
            } else {
              throw unexpectedValue(field, value);
            }
            cos.writeInt64(fieldNum, micros);
            return;
          }
        case DATE:
          {
            int days;
            if (value instanceof String) {
              days = (int) LocalDate.parse((String) value).toEpochDay();
            } else if (value instanceof LocalDate) {
              days = (int) ((LocalDate) value).toEpochDay();
            } else if (value instanceof org.joda.time.LocalDate) {
              days =
                  Days.daysBetween(
                          org.joda.time.Instant.EPOCH.toDateTime().toLocalDate(),
                          (org.joda.time.LocalDate) value)
                      .getDays();
            } else if (value instanceof Integer || value instanceof Long) {
              days = ((Number) value).intValue();
            } else {
              throw unexpectedValue(field, value);
            }
            cos.writeInt32(fieldNum, days);
            return;
          }
        case TIME:
          {
            long packed;
            if (value instanceof String) {
              packed = CivilTimeEncoder.encodePacked64TimeMicros(LocalTime.parse((String) value));
            } else if (value instanceof Number) {
              packed = ((Number) value).longValue();
            } else if (value instanceof LocalTime) {
              packed = CivilTimeEncoder.encodePacked64TimeMicros((LocalTime) value);
            } else if (value instanceof org.joda.time.LocalTime) {
              packed = CivilTimeEncoder.encodePacked64TimeMicros((org.joda.time.LocalTime) value);
            } else {
              throw unexpectedValue(field, value);
            }
            cos.writeInt64(fieldNum, packed);
            return;
          }
        case DATETIME:
          {
            long packed;
            if (value instanceof String) {
              try {
                packed =
                    CivilTimeEncoder.encodePacked64DatetimeMicros(
                        LocalDateTime.parse((String) value));
              } catch (DateTimeParseException e2) {
                packed =
                    CivilTimeEncoder.encodePacked64DatetimeMicros(
                        LocalDateTime.parse((String) value, DATETIME_SPACE_FORMATTER));
              }
            } else if (value instanceof Number) {
              packed = ((Number) value).longValue();
            } else if (value instanceof LocalDateTime) {
              packed = CivilTimeEncoder.encodePacked64DatetimeMicros((LocalDateTime) value);
            } else if (value instanceof org.joda.time.LocalDateTime) {
              packed =
                  CivilTimeEncoder.encodePacked64DatetimeMicros(
                      (org.joda.time.LocalDateTime) value);
            } else {
              throw unexpectedValue(field, value);
            }
            cos.writeInt64(fieldNum, packed);
            return;
          }
        case NUMERIC:
          {
            ByteString bs;
            if (value instanceof String) {
              bs =
                  BigDecimalByteStringEncoder.encodeToNumericByteString(
                      new BigDecimal((String) value));
            } else if (value instanceof BigDecimal) {
              bs = BigDecimalByteStringEncoder.encodeToNumericByteString((BigDecimal) value);
            } else if (value instanceof Double || value instanceof Float) {
              bs =
                  BigDecimalByteStringEncoder.encodeToNumericByteString(
                      BigDecimal.valueOf(((Number) value).doubleValue()));
            } else if (value instanceof Short
                || value instanceof Integer
                || value instanceof Long) {
              bs =
                  BigDecimalByteStringEncoder.encodeToNumericByteString(
                      BigDecimal.valueOf(((Number) value).longValue()));
            } else {
              throw unexpectedValue(field, value);
            }
            cos.writeBytes(fieldNum, bs);
            return;
          }
        case BIGNUMERIC:
          {
            ByteString bs;
            if (value instanceof String) {
              bs =
                  BigDecimalByteStringEncoder.encodeToBigNumericByteString(
                      new BigDecimal((String) value));
            } else if (value instanceof BigDecimal) {
              bs = BigDecimalByteStringEncoder.encodeToBigNumericByteString((BigDecimal) value);
            } else if (value instanceof Double || value instanceof Float) {
              bs =
                  BigDecimalByteStringEncoder.encodeToBigNumericByteString(
                      BigDecimal.valueOf(((Number) value).doubleValue()));
            } else if (value instanceof Short
                || value instanceof Integer
                || value instanceof Long) {
              bs =
                  BigDecimalByteStringEncoder.encodeToBigNumericByteString(
                      BigDecimal.valueOf(((Number) value).longValue()));
            } else {
              throw unexpectedValue(field, value);
            }
            cos.writeBytes(fieldNum, bs);
            return;
          }
        case STRUCT:
          if (!(value instanceof AbstractMap)) {
            throw unexpectedValue(field, value);
          }
          if (value instanceof TableRow && ((TableRow) value).get("f") instanceof List) {
            throw new FallbackToDynamicMessageException();
          }
          CompiledTableRowSerializer nested =
              Preconditions.checkStateNotNull(field.nestedSerializer);
          DirectProtoWriter nestedCos = stack.acquire(depth + 1);
          nested.writeMap(
              (AbstractMap<String, Object>) value, nestedCos, stack, depth + 1, null, null);
          cos.writeByteArray(fieldNum, nestedCos.rawBuf(), 0, nestedCos.rawCount());
          return;
        default:
          throw new RuntimeException("Unknown type " + field.bqType);
      }
    }

    private static SchemaDoesntMatchException unexpectedValue(
        CompiledTableRowField field, @Nullable Object value) {
      return new SchemaDoesntMatchException(
          "Unexpected value: "
              + value
              + ", type: "
              + (value == null ? "null" : value.getClass())
              + ". Table field name: "
              + field.fullName
              + ", type: "
              + field.bqType);
    }
  }

  // =========================================================================
  // 2. Compiled Beam Row -> Proto bytes serializer
  // =========================================================================

  static final class CompiledBeamRowSerializer {
    private final Schema expectedSchema;
    private volatile @Nullable Schema lastMatchedSchema;
    private final int fieldCount;
    private final BeamFieldWriter[] fieldWriters;
    private final boolean[] nullable;
    private final String[] fieldNames;
    private final int cdcChangeTypeFieldNumber;
    private final int cdcChangeSqnFieldNumber;

    @FunctionalInterface
    private interface BeamFieldWriter {
      void write(Object value, DirectProtoWriter cos, BufferStack stack, int depth)
          throws IOException;
    }

    static CompiledBeamRowSerializer compile(Schema schema, Descriptor descriptor) {
      int n = schema.getFieldCount();
      BeamFieldWriter[] writers = new BeamFieldWriter[n];
      boolean[] nullableArr = new boolean[n];
      String[] names = new String[n];
      for (int i = 0; i < n; i++) {
        Field f = schema.getField(i);
        names[i] = f.getName();
        FieldType ft = f.getType();
        nullableArr[i] = ft.getNullable();
        FieldDescriptor fd =
            Preconditions.checkStateNotNull(
                descriptor.findFieldByName(f.getName().toLowerCase(Locale.ROOT)),
                "Missing proto field %s",
                f.getName());
        writers[i] = compileFieldWriter(fd, ft);
      }
      @Nullable FieldDescriptor cdcTypeFd =
          descriptor.findFieldByName(StorageApiCDC.CHANGE_TYPE_COLUMN);
      @Nullable FieldDescriptor cdcSqnFd =
          descriptor.findFieldByName(StorageApiCDC.CHANGE_SQN_COLUMN);
      return new CompiledBeamRowSerializer(
          schema,
          writers,
          nullableArr,
          names,
          cdcTypeFd != null ? cdcTypeFd.getNumber() : -1,
          cdcSqnFd != null ? cdcSqnFd.getNumber() : -1);
    }

    private CompiledBeamRowSerializer(
        Schema expectedSchema,
        BeamFieldWriter[] fieldWriters,
        boolean[] nullable,
        String[] fieldNames,
        int cdcChangeTypeFieldNumber,
        int cdcChangeSqnFieldNumber) {
      this.expectedSchema = expectedSchema;
      this.fieldCount = fieldWriters.length;
      this.fieldWriters = fieldWriters;
      this.nullable = nullable;
      this.fieldNames = fieldNames;
      this.cdcChangeTypeFieldNumber = cdcChangeTypeFieldNumber;
      this.cdcChangeSqnFieldNumber = cdcChangeSqnFieldNumber;
    }

    @SuppressWarnings("ReferenceEquality")
    boolean matchesSchema(Schema schema) {
      if (schema == expectedSchema || schema == lastMatchedSchema) {
        return true;
      }
      if (schemasStructurallyCompatible(schema, expectedSchema)) {
        lastMatchedSchema = schema;
        return true;
      }
      return false;
    }

    @SuppressWarnings("ReferenceEquality")
    private static boolean schemasStructurallyCompatible(Schema actual, Schema expected) {
      if (actual == expected) {
        return true;
      }
      int count = expected.getFieldCount();
      if (actual.getFieldCount() != count) {
        return false;
      }
      for (int i = 0; i < count; i++) {
        Field af = actual.getField(i);
        Field ef = expected.getField(i);
        if (!af.getName().equalsIgnoreCase(ef.getName())) {
          return false;
        }
        if (!fieldTypesCompatible(af.getType(), ef.getType())) {
          return false;
        }
      }
      return true;
    }

    @SuppressWarnings("ReferenceEquality")
    private static boolean fieldTypesCompatible(FieldType actual, FieldType expected) {
      if (actual == expected) {
        return true;
      }
      if (actual.getTypeName() != expected.getTypeName()
          || actual.getNullable() != expected.getNullable()) {
        return false;
      }
      switch (expected.getTypeName()) {
        case ROW:
          @Nullable Schema aRow = actual.getRowSchema();
          @Nullable Schema eRow = expected.getRowSchema();
          return aRow != null && eRow != null && schemasStructurallyCompatible(aRow, eRow);
        case ARRAY:
        case ITERABLE:
          @Nullable FieldType aElem = actual.getCollectionElementType();
          @Nullable FieldType eElem = expected.getCollectionElementType();
          return aElem != null && eElem != null && fieldTypesCompatible(aElem, eElem);
        case MAP:
          @Nullable FieldType aKey = actual.getMapKeyType();
          @Nullable FieldType eKey = expected.getMapKeyType();
          @Nullable FieldType aVal = actual.getMapValueType();
          @Nullable FieldType eVal = expected.getMapValueType();
          return aKey != null
              && eKey != null
              && aVal != null
              && eVal != null
              && fieldTypesCompatible(aKey, eKey)
              && fieldTypesCompatible(aVal, eVal);
        case LOGICAL_TYPE:
          return logicalTypesCompatible(actual.getLogicalType(), expected.getLogicalType());
        default:
          return true;
      }
    }

    @SuppressWarnings("ReferenceEquality")
    private static boolean logicalTypesCompatible(
        Schema.@Nullable LogicalType<?, ?> actual, Schema.@Nullable LogicalType<?, ?> expected) {
      if (actual == expected) {
        return true;
      }
      if (actual == null || expected == null) {
        return false;
      }
      // Most Beam LogicalType implementations (e.g. MicrosInstant, Date, Time, DateTime,
      // NanosInstant) inherit Object.equals, so compare by identifier, argument type, and
      // argument value to match Schema.FieldType.equals semantics across deserialized schemas.
      if (!Objects.equals(actual.getIdentifier(), expected.getIdentifier())) {
        return false;
      }
      Object aArg = actual.getArgument();
      Object eArg = expected.getArgument();
      if (aArg == null) {
        return eArg == null;
      }
      if (!Objects.equals(actual.getArgumentType(), expected.getArgumentType())) {
        return false;
      }
      return Row.Equals.deepEquals(aArg, eArg, actual.getArgumentType());
    }

    byte[] serialize(Row row, @Nullable String changeType, @Nullable String changeSequenceNum)
        throws IOException {
      BufferStack stack = BUFFER_STACK.get();
      DirectProtoWriter cos = stack.acquire(0);
      writeRow(row, cos, stack, 0, changeType, changeSequenceNum);
      return cos.toByteArray();
    }

    private void writeRow(
        Row row,
        DirectProtoWriter cos,
        BufferStack stack,
        int depth,
        @Nullable String changeType,
        @Nullable String changeSequenceNum)
        throws IOException {
      if (row instanceof RowWithStorage) {
        @Nullable Object[] vals = ((RowWithStorage) row).getRawArray();
        for (int i = 0; i < fieldCount; i++) {
          @Nullable Object v = vals[i];
          if (v == null) {
            if (!nullable[i]) {
              throw new IllegalArgumentException(
                  "Received null value for non-nullable field " + fieldNames[i]);
            }
          } else {
            fieldWriters[i].write(v, cos, stack, depth);
          }
        }
      } else {
        for (int i = 0; i < fieldCount; i++) {
          @Nullable Object v = row.getValue(i);
          if (v == null) {
            if (!nullable[i]) {
              throw new IllegalArgumentException(
                  "Received null value for non-nullable field " + fieldNames[i]);
            }
          } else {
            fieldWriters[i].write(v, cos, stack, depth);
          }
        }
      }
      if (changeType != null) {
        cos.writeString(cdcChangeTypeFieldNumber, changeType);
        cos.writeString(
            cdcChangeSqnFieldNumber, Preconditions.checkStateNotNull(changeSequenceNum));
      }
    }

    @SuppressWarnings("unchecked")
    private static BeamFieldWriter compileFieldWriter(FieldDescriptor fd, FieldType ft) {
      int fieldNum = fd.getNumber();
      TypeName typeName = ft.getTypeName();
      switch (typeName) {
        case INT64:
          return (v, cos, st, d) -> cos.writeInt64(fieldNum, (Long) v);
        case INT32:
          return (v, cos, st, d) -> cos.writeInt64(fieldNum, ((Integer) v).longValue());
        case INT16:
          return (v, cos, st, d) -> cos.writeInt64(fieldNum, ((Short) v).longValue());
        case BYTE:
          return (v, cos, st, d) -> cos.writeInt64(fieldNum, ((Byte) v).longValue());
        case DOUBLE:
          return (v, cos, st, d) -> cos.writeDouble(fieldNum, (Double) v);
        case FLOAT:
          return (v, cos, st, d) -> cos.writeDouble(fieldNum, Double.parseDouble(v.toString()));
        case STRING:
          return (v, cos, st, d) -> cos.writeString(fieldNum, (String) v);
        case BOOLEAN:
          return (v, cos, st, d) -> cos.writeBool(fieldNum, (Boolean) v);
        case DATETIME:
          return (v, cos, st, d) ->
              cos.writeInt64(fieldNum, ((ReadableInstant) v).getMillis() * 1000L);
        case BYTES:
          return (v, cos, st, d) -> {
            if (v instanceof byte[]) {
              cos.writeByteArray(fieldNum, (byte[]) v);
            } else if (v instanceof ByteBuffer) {
              ByteBuffer bb = (ByteBuffer) v;
              if (bb.hasArray()) {
                cos.writeByteArray(
                    fieldNum, bb.array(), bb.arrayOffset() + bb.position(), bb.remaining());
              } else {
                cos.writeBytes(fieldNum, ByteString.copyFrom(bb.duplicate()));
              }
            } else if (v instanceof String) {
              cos.writeString(fieldNum, (String) v);
            } else {
              throw new ClassCastException(
                  String.format(
                      "Cannot cast %s to a compatible object to build ByteString.", v.getClass()));
            }
          };
        case DECIMAL:
          return (v, cos, st, d) ->
              cos.writeBytes(
                  fieldNum, BeamRowToStorageApiProto.serializeBigDecimalToNumeric((BigDecimal) v));
        case LOGICAL_TYPE:
          {
            Schema.LogicalType<?, ?> lt = Preconditions.checkArgumentNotNull(ft.getLogicalType());
            String id = lt.getIdentifier();
            if (SqlTypes.TIMESTAMP.getIdentifier().equals(id)) {
              return (v, cos, st, d) -> {
                Instant inst = (Instant) v;
                long sec = inst.getEpochSecond();
                long micros =
                    sec >= 0
                        ? Math.addExact(
                            Math.multiplyExact(sec, 1_000_000L), inst.getNano() / 1_000L)
                        : ChronoUnit.MICROS.between(Instant.EPOCH, inst);
                cos.writeInt64(fieldNum, micros);
              };
            } else if (SqlTypes.DATE.getIdentifier().equals(id)) {
              return (v, cos, st, d) ->
                  cos.writeInt32(fieldNum, (int) ((LocalDate) v).toEpochDay());
            } else if (SqlTypes.TIME.getIdentifier().equals(id)) {
              return (v, cos, st, d) ->
                  cos.writeInt64(
                      fieldNum, CivilTimeEncoder.encodePacked64TimeMicros((LocalTime) v));
            } else if (SqlTypes.DATETIME.getIdentifier().equals(id)) {
              return (v, cos, st, d) ->
                  cos.writeInt64(
                      fieldNum, CivilTimeEncoder.encodePacked64DatetimeMicros((LocalDateTime) v));
            } else if (Timestamp.IDENTIFIER.equals(id) || NanosInstant.IDENTIFIER.equals(id)) {
              return (v, cos, st, d) -> {
                Instant inst = (Instant) v;
                writeTimestampPicos(cos, fieldNum, inst.getEpochSecond(), inst.getNano() * 1000L);
              };
            } else if (EnumerationType.IDENTIFIER.equals(id)) {
              EnumerationType enumType = (EnumerationType) lt;
              return (v, cos, st, d) ->
                  cos.writeString(fieldNum, enumType.toString((EnumerationType.Value) v));
            } else {
              throw new RuntimeException("Unsupported logical type " + id);
            }
          }
        case ROW:
          {
            CompiledBeamRowSerializer nested =
                compile(Preconditions.checkArgumentNotNull(ft.getRowSchema()), fd.getMessageType());
            return (v, cos, st, d) -> {
              DirectProtoWriter nestedCos = st.acquire(d + 1);
              nested.writeRow((Row) v, nestedCos, st, d + 1, null, null);
              cos.writeByteArray(fieldNum, nestedCos.rawBuf(), 0, nestedCos.rawCount());
            };
          }
        case ARRAY:
        case ITERABLE:
          {
            FieldType elemType = Preconditions.checkArgumentNotNull(ft.getCollectionElementType());
            BeamFieldWriter elemWriter = compileFieldWriter(fd, elemType);
            return (v, cos, st, d) -> {
              if (v instanceof List) {
                List<Object> list = (List<Object>) v;
                for (int i = 0, len = list.size(); i < len; i++) {
                  Object elem = list.get(i);
                  if (elem != null) {
                    elemWriter.write(elem, cos, st, d);
                  }
                }
              } else {
                for (Object elem : (Iterable<Object>) v) {
                  if (elem != null) {
                    elemWriter.write(elem, cos, st, d);
                  }
                }
              }
            };
          }
        case MAP:
          {
            Descriptor entryDesc = fd.getMessageType();
            FieldDescriptor keyFd =
                Preconditions.checkStateNotNull(entryDesc.findFieldByName("key"));
            FieldDescriptor valFd =
                Preconditions.checkStateNotNull(entryDesc.findFieldByName("value"));
            BeamFieldWriter keyWriter =
                compileFieldWriter(keyFd, Preconditions.checkArgumentNotNull(ft.getMapKeyType()));
            BeamFieldWriter valWriter =
                compileFieldWriter(valFd, Preconditions.checkArgumentNotNull(ft.getMapValueType()));
            return (v, cos, st, d) -> {
              Map<Object, Object> map = (Map<Object, Object>) v;
              for (Map.Entry<Object, Object> entry : map.entrySet()) {
                DirectProtoWriter entryCos = st.acquire(d + 1);
                if (entry.getKey() != null) {
                  keyWriter.write(entry.getKey(), entryCos, st, d + 1);
                }
                if (entry.getValue() != null) {
                  valWriter.write(entry.getValue(), entryCos, st, d + 1);
                }
                cos.writeByteArray(fieldNum, entryCos.rawBuf(), 0, entryCos.rawCount());
              }
            };
          }
        default:
          throw new RuntimeException("Unexpected beam type " + ft);
      }
    }
  }

  // =========================================================================
  // 3. Compiled Avro GenericRecord -> Proto bytes serializer
  // =========================================================================

  static final class CompiledGenericRecordSerializer {
    private final org.apache.avro.Schema expectedSchema;
    private final int fieldCount;
    private final AvroFieldWriter[] fieldWriters;
    private final boolean[] nullable;
    private final String[] protoFieldNames;
    private final int cdcChangeTypeFieldNumber;
    private final int cdcChangeSqnFieldNumber;

    @FunctionalInterface
    private interface AvroFieldWriter {
      void write(Object value, DirectProtoWriter cos, BufferStack stack, int depth)
          throws IOException;
    }

    static CompiledGenericRecordSerializer compile(
        org.apache.avro.Schema avroSchema, Descriptor descriptor) {
      com.google.common.base.Preconditions.checkArgument(
          avroSchema.getType() == org.apache.avro.Schema.Type.RECORD,
          "Expected Avro RECORD schema, got %s",
          avroSchema.getType());
      List<org.apache.avro.Schema.Field> fields = avroSchema.getFields();
      int n = fields.size();
      AvroFieldWriter[] writers = new AvroFieldWriter[n];
      boolean[] nullableArr = new boolean[n];
      String[] protoNames = new String[n];
      Set<String> matchedProtoFields = new HashSet<>(n);
      for (int i = 0; i < n; i++) {
        org.apache.avro.Schema.Field f = fields.get(i);
        @Nullable FieldDescriptor fd = findFieldByLowerName(descriptor, f.name());
        if (fd == null) {
          throw new IllegalArgumentException("Missing proto field " + f.name());
        }
        matchedProtoFields.add(fd.getName());
        boolean avroAllowsNull =
            f.schema().getType() == org.apache.avro.Schema.Type.UNION
                && f.schema().getTypes().stream()
                    .anyMatch(t -> t.getType() == org.apache.avro.Schema.Type.NULL);
        nullableArr[i] = fd.isOptional() || (fd.isRepeated() && avroAllowsNull);
        protoNames[i] = fd.getName();
        writers[i] = compileFieldWriter(fd, f.schema(), false);
      }
      for (FieldDescriptor fd : descriptor.getFields()) {
        if (fd.isRequired() && !matchedProtoFields.contains(fd.getName())) {
          throw new IllegalArgumentException(
              "Avro schema is missing required proto field " + fd.getName());
        }
      }
      @Nullable FieldDescriptor cdcTypeFd =
          descriptor.findFieldByName(StorageApiCDC.CHANGE_TYPE_COLUMN);
      @Nullable FieldDescriptor cdcSqnFd =
          descriptor.findFieldByName(StorageApiCDC.CHANGE_SQN_COLUMN);
      return new CompiledGenericRecordSerializer(
          avroSchema,
          writers,
          nullableArr,
          protoNames,
          cdcTypeFd != null ? cdcTypeFd.getNumber() : -1,
          cdcSqnFd != null ? cdcSqnFd.getNumber() : -1);
    }

    private CompiledGenericRecordSerializer(
        org.apache.avro.Schema expectedSchema,
        AvroFieldWriter[] fieldWriters,
        boolean[] nullable,
        String[] protoFieldNames,
        int cdcChangeTypeFieldNumber,
        int cdcChangeSqnFieldNumber) {
      this.expectedSchema = expectedSchema;
      this.fieldCount = fieldWriters.length;
      this.fieldWriters = fieldWriters;
      this.nullable = nullable;
      this.protoFieldNames = protoFieldNames;
      this.cdcChangeTypeFieldNumber = cdcChangeTypeFieldNumber;
      this.cdcChangeSqnFieldNumber = cdcChangeSqnFieldNumber;
    }

    @SuppressWarnings("ReferenceEquality")
    boolean matchesSchema(org.apache.avro.Schema schema) {
      return schema == expectedSchema;
    }

    byte[] serialize(
        GenericRecord record, @Nullable String changeType, @Nullable String changeSequenceNum)
        throws IOException {
      BufferStack stack = BUFFER_STACK.get();
      DirectProtoWriter cos = stack.acquire(0);
      writeRecord(record, cos, stack, 0, changeType, changeSequenceNum);
      return cos.toByteArray();
    }

    private void writeRecord(
        GenericRecord record,
        DirectProtoWriter cos,
        BufferStack stack,
        int depth,
        @Nullable String changeType,
        @Nullable String changeSequenceNum)
        throws IOException {
      for (int i = 0; i < fieldCount; i++) {
        @Nullable Object v = record.get(i);
        if (v == null) {
          if (!nullable[i]) {
            throw new IllegalArgumentException(
                "Received null value for non-nullable field " + protoFieldNames[i]);
          }
        } else {
          fieldWriters[i].write(v, cos, stack, depth);
        }
      }
      if (changeType != null) {
        cos.writeString(cdcChangeTypeFieldNumber, changeType);
        cos.writeString(
            cdcChangeSqnFieldNumber, Preconditions.checkStateNotNull(changeSequenceNum));
      }
    }

    private static @Nullable FieldDescriptor findFieldByLowerName(
        Descriptor descriptor, String name) {
      String lower = name.toLowerCase(Locale.ROOT);
      String protoName =
          BigQuerySchemaUtil.isProtoCompatible(lower)
              ? lower
              : BigQuerySchemaUtil.generatePlaceholderFieldName(lower);
      return descriptor.findFieldByName(protoName);
    }

    private static void requireProtoType(
        FieldDescriptor fd, FieldDescriptor.Type expectedType, boolean insideRepeated) {
      if (!insideRepeated && fd.isRepeated()) {
        throw new IllegalArgumentException(
            "Expected singular proto field for " + fd.getName() + ", found repeated");
      }
      if (fd.getType() != expectedType) {
        throw new IllegalArgumentException(
            "Proto field "
                + fd.getName()
                + " has type "
                + fd.getType()
                + ", expected "
                + expectedType);
      }
    }

    @SuppressWarnings("unchecked")
    private static AvroFieldWriter compileFieldWriter(
        FieldDescriptor fd, org.apache.avro.Schema schema, boolean insideRepeated) {
      int fieldNum = fd.getNumber();
      if (schema.getType() == org.apache.avro.Schema.Type.UNION) {
        TypeWithNullability twn = TypeWithNullability.create(schema);
        com.google.common.base.Preconditions.checkState(
            twn.getType().getType() != org.apache.avro.Schema.Type.UNION,
            "Multiple non-null union types are not supported.");
        return compileFieldWriter(fd, twn.getType(), insideRepeated);
      }
      switch (schema.getType()) {
        case RECORD:
          {
            requireProtoType(fd, FieldDescriptor.Type.MESSAGE, insideRepeated);
            Descriptor nestedDescriptor = fd.getMessageType();
            CompiledGenericRecordSerializer nested = compile(schema, nestedDescriptor);
            return (v, cos, st, d) -> {
              GenericRecord nestedRec = (GenericRecord) v;
              if (nested.matchesSchema(nestedRec.getSchema())) {
                DirectProtoWriter nestedCos = st.acquire(d + 1);
                nested.writeRecord(nestedRec, nestedCos, st, d + 1, null, null);
                cos.writeByteArray(fieldNum, nestedCos.rawBuf(), 0, nestedCos.rawCount());
              } else {
                com.google.protobuf.DynamicMessage msg =
                    AvroGenericRecordToStorageApiProto.messageFromGenericRecord(
                        nestedDescriptor, nestedRec, null, (String) null);
                byte[] fallbackBytes = msg.toByteArray();
                cos.writeByteArray(fieldNum, fallbackBytes, 0, fallbackBytes.length);
              }
            };
          }
        case ARRAY:
          {
            if (insideRepeated) {
              throw new IllegalArgumentException("Nested arrays are not supported by BigQuery.");
            }
            if (!fd.isRepeated()) {
              throw new IllegalArgumentException(
                  "Expected repeated proto field for array " + fd.getName());
            }
            org.apache.avro.Schema elemSchema =
                Preconditions.checkArgumentNotNull(schema.getElementType());
            AvroFieldWriter elemWriter = compileFieldWriter(fd, elemSchema, true);
            String fieldName = fd.getName();
            return (v, cos, st, d) -> {
              if (v instanceof List) {
                List<@Nullable Object> list = (List<@Nullable Object>) v;
                for (int i = 0, len = list.size(); i < len; i++) {
                  @Nullable Object elem = list.get(i);
                  if (elem == null) {
                    throw new NullPointerException("Null element in repeated field " + fieldName);
                  }
                  elemWriter.write(elem, cos, st, d);
                }
              } else {
                for (@Nullable Object elem : (Iterable<@Nullable Object>) v) {
                  if (elem == null) {
                    throw new NullPointerException("Null element in repeated field " + fieldName);
                  }
                  elemWriter.write(elem, cos, st, d);
                }
              }
            };
          }
        case MAP:
          {
            if (insideRepeated
                || !fd.isRepeated()
                || fd.getType() != FieldDescriptor.Type.MESSAGE) {
              throw new IllegalArgumentException(
                  "Expected repeated MESSAGE proto field for map " + fd.getName());
            }
            Descriptor entryDesc = fd.getMessageType();
            FieldDescriptor keyFd =
                Preconditions.checkStateNotNull(entryDesc.findFieldByName("key"));
            FieldDescriptor valFd =
                Preconditions.checkStateNotNull(entryDesc.findFieldByName("value"));
            boolean keyRequired = keyFd.isRequired();
            boolean valRequired = valFd.isRequired();
            AvroFieldWriter keyWriter =
                compileFieldWriter(
                    keyFd,
                    org.apache.avro.Schema.create(org.apache.avro.Schema.Type.STRING),
                    false);
            AvroFieldWriter valWriter =
                compileFieldWriter(
                    valFd, org.apache.avro.Schema.create(schema.getValueType().getType()), false);
            String fieldName = fd.getName();
            return (v, cos, st, d) -> {
              Map<@Nullable CharSequence, @Nullable Object> map =
                  (Map<@Nullable CharSequence, @Nullable Object>) v;
              for (Map.Entry<@Nullable CharSequence, @Nullable Object> entry : map.entrySet()) {
                @Nullable CharSequence key = entry.getKey();
                @Nullable Object val = entry.getValue();
                if (key == null && keyRequired) {
                  throw new NullPointerException("Null key in map field " + fieldName);
                }
                if (val == null && valRequired) {
                  throw new NullPointerException("Null value in map field " + fieldName);
                }
                DirectProtoWriter entryCos = st.acquire(d + 1);
                if (key != null) {
                  keyWriter.write(key, entryCos, st, d + 1);
                }
                if (val != null) {
                  valWriter.write(val, entryCos, st, d + 1);
                }
                cos.writeByteArray(fieldNum, entryCos.rawBuf(), 0, entryCos.rawCount());
              }
            };
          }
        default:
          return compileScalarWriter(fd, schema, insideRepeated);
      }
    }

    private static boolean isPureAscii(byte[] bytes, int len) {
      for (int i = 0; i < len; i++) {
        if (bytes[i] < 0) {
          return false;
        }
      }
      return true;
    }

    private static AvroFieldWriter compileScalarWriter(
        FieldDescriptor fd, org.apache.avro.Schema schema, boolean insideRepeated) {
      int fieldNum = fd.getNumber();
      if (TIMESTAMP_NANOS_LOGICAL_TYPE.equals(schema.getProp("logicalType"))) {
        requireProtoType(fd, FieldDescriptor.Type.MESSAGE, insideRepeated);
        Descriptor msgType = fd.getMessageType();
        @Nullable FieldDescriptor secFd = msgType.findFieldByName("seconds");
        @Nullable FieldDescriptor picoFd = msgType.findFieldByName("picoseconds");
        if (secFd == null
            || picoFd == null
            || secFd.getNumber() != 1
            || picoFd.getNumber() != 2
            || secFd.getType() != FieldDescriptor.Type.INT64
            || picoFd.getType() != FieldDescriptor.Type.INT64) {
          throw new IllegalArgumentException(
              "Proto field " + fd.getName() + " is not a valid TimestampPicos message");
        }
        return (v, cos, st, d) -> {
          com.google.common.base.Preconditions.checkArgument(
              v instanceof Long, "Expecting a value as Long type (timestamp-nanos).");
          long nanos = (Long) v;
          long seconds = nanos / NANOS_PER_SECOND;
          long nanoAdj = nanos % NANOS_PER_SECOND;
          if (nanos < 0 && nanoAdj != 0) {
            seconds -= 1;
            nanoAdj += NANOS_PER_SECOND;
          }
          writeTimestampPicos(cos, fieldNum, seconds, nanoAdj * PICOS_PER_NANO);
        };
      }
      LogicalType lt = LogicalTypes.fromSchema(schema);
      if (lt != null) {
        switch (lt.getName()) {
          case "date":
            requireProtoType(fd, FieldDescriptor.Type.INT32, insideRepeated);
            return (v, cos, st, d) ->
                cos.writeInt32(fieldNum, AvroGenericRecordToStorageApiProto.convertDate(v));
          case "time-micros":
            requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
            return (v, cos, st, d) ->
                cos.writeInt64(fieldNum, AvroGenericRecordToStorageApiProto.convertTime(v, true));
          case "time-millis":
            requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
            return (v, cos, st, d) ->
                cos.writeInt64(fieldNum, AvroGenericRecordToStorageApiProto.convertTime(v, false));
          case "decimal":
            requireProtoType(fd, FieldDescriptor.Type.BYTES, insideRepeated);
            return (v, cos, st, d) ->
                cos.writeBytes(fieldNum, AvroGenericRecordToStorageApiProto.convertDecimal(lt, v));
          case "timestamp-micros":
            requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
            return (v, cos, st, d) -> {
              if (v instanceof Long) {
                cos.writeInt64(fieldNum, (Long) v);
              } else {
                cos.writeInt64(
                    fieldNum, AvroGenericRecordToStorageApiProto.convertTimestamp(v, true));
              }
            };
          case "timestamp-millis":
            requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
            return (v, cos, st, d) -> {
              if (v instanceof Long) {
                cos.writeInt64(fieldNum, ((Long) v) * 1_000L);
              } else {
                cos.writeInt64(
                    fieldNum, AvroGenericRecordToStorageApiProto.convertTimestamp(v, false));
              }
            };
          case "local-timestamp-micros":
            requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
            return (v, cos, st, d) ->
                cos.writeInt64(
                    fieldNum, AvroGenericRecordToStorageApiProto.convertDateTime(v, true));
          case "local-timestamp-millis":
            requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
            return (v, cos, st, d) ->
                cos.writeInt64(
                    fieldNum, AvroGenericRecordToStorageApiProto.convertDateTime(v, false));
          case "uuid":
            requireProtoType(fd, FieldDescriptor.Type.STRING, insideRepeated);
            return (v, cos, st, d) ->
                cos.writeString(fieldNum, AvroGenericRecordToStorageApiProto.convertUUID(v));
          default:
            throw new IllegalArgumentException("Unsupported logical type " + lt.getName());
        }
      }

      switch (schema.getType()) {
        case LONG:
          requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
          return (v, cos, st, d) -> cos.writeInt64(fieldNum, (Long) v);
        case INT:
          requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
          return (v, cos, st, d) -> cos.writeInt64(fieldNum, (long) (Integer) v);
        case DOUBLE:
          requireProtoType(fd, FieldDescriptor.Type.DOUBLE, insideRepeated);
          return (v, cos, st, d) -> cos.writeDouble(fieldNum, (Double) v);
        case FLOAT:
          requireProtoType(fd, FieldDescriptor.Type.DOUBLE, insideRepeated);
          return (v, cos, st, d) ->
              cos.writeDouble(fieldNum, Double.parseDouble(Float.toString((Float) v)));
        case BOOLEAN:
          requireProtoType(fd, FieldDescriptor.Type.BOOL, insideRepeated);
          return (v, cos, st, d) -> cos.writeBool(fieldNum, (Boolean) v);
        case STRING:
          requireProtoType(fd, FieldDescriptor.Type.STRING, insideRepeated);
          return (v, cos, st, d) -> {
            if (v instanceof Utf8) {
              Utf8 utf8 = (Utf8) v;
              byte[] bytes = utf8.getBytes();
              int len = utf8.getByteLength();
              if (isPureAscii(bytes, len)) {
                cos.writeByteArray(fieldNum, bytes, 0, len);
              } else {
                cos.writeString(fieldNum, utf8.toString());
              }
            } else {
              cos.writeString(fieldNum, v.toString());
            }
          };
        case ENUM:
          requireProtoType(fd, FieldDescriptor.Type.STRING, insideRepeated);
          return (v, cos, st, d) -> cos.writeString(fieldNum, v.toString());
        case FIXED:
          requireProtoType(fd, FieldDescriptor.Type.BYTES, insideRepeated);
          return (v, cos, st, d) -> cos.writeByteArray(fieldNum, ((GenericData.Fixed) v).bytes());
        case BYTES:
          requireProtoType(fd, FieldDescriptor.Type.BYTES, insideRepeated);
          return (v, cos, st, d) -> {
            if (v instanceof ByteBuffer) {
              ByteBuffer bb = (ByteBuffer) v;
              if (bb.hasArray()) {
                cos.writeByteArray(
                    fieldNum, bb.array(), bb.arrayOffset() + bb.position(), bb.remaining());
              } else {
                cos.writeBytes(fieldNum, ByteString.copyFrom(bb.duplicate()));
              }
            } else if (v instanceof byte[]) {
              cos.writeByteArray(fieldNum, (byte[]) v);
            } else {
              cos.writeBytes(fieldNum, AvroGenericRecordToStorageApiProto.convertBytes(v));
            }
          };
        default:
          throw new RuntimeException("Unexpected avro type " + schema);
      }
    }
  }
}
