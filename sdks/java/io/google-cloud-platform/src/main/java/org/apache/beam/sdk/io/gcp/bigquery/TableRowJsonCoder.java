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

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.core.StreamWriteFeature;
import com.fasterxml.jackson.core.io.NumberOutput;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.joda.JodaModule;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.google.api.client.util.ArrayMap;
import com.google.api.client.util.Data;
import com.google.api.client.util.GenericData;
import com.google.api.services.bigquery.model.TableDataInsertAllRequest;
import com.google.api.services.bigquery.model.TableRow;
import com.google.common.io.ByteStreams;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.RandomAccess;
import java.util.Set;
import org.apache.beam.sdk.coders.AtomicCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.util.RowJsonUtils;
import org.apache.beam.sdk.util.VarInt;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.checkerframework.checker.nullness.qual.Nullable;

/** A {@link Coder} that encodes BigQuery {@link TableRow} objects in their native JSON format. */
public class TableRowJsonCoder extends AtomicCoder<TableRow> {

  private static final int INITIAL_BUFFER_SIZE = 4096;
  private static final int MAX_REUSABLE_BUFFER_SIZE = 65536;
  private static final int MAX_DIRECT_ENCODE_BYTES = 262144;
  private static final int MAX_DIRECT_DEPTH = 64;
  private static final byte[] NULL_BYTES = {'n', 'u', 'l', 'l'};
  private static final byte[] TRUE_BYTES = {'t', 'r', 'u', 'e'};
  private static final byte[] FALSE_BYTES = {'f', 'a', 'l', 's', 'e'};
  private static final byte[] MIN_INT_BYTES =
      "-2147483648".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
  private static final byte[] MIN_LONG_BYTES =
      "-9223372036854775808".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
  private static final byte[] HEX_UPPER = {
    '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'A', 'B', 'C', 'D', 'E', 'F'
  };
  private static final byte[] ASCII_SAFE = new byte[128];

  static {
    for (int i = 0x20; i < 0x7F; i++) {
      ASCII_SAFE[i] = (byte) ((i != '"' && i != '\\') ? 1 : 0);
    }
  }

  private static final byte[] INSERT_ALL_IGNORE_UNKNOWN_PREFIX =
      "\"ignoreUnknownValues\":".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
  private static final byte[] INSERT_ALL_SKIP_INVALID_PREFIX =
      "\"skipInvalidRows\":".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
  private static final byte[] INSERT_ALL_ROWS_PREFIX =
      "\"rows\":[".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
  private static final byte[] INSERT_ID_PREFIX =
      "\"insertId\":".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
  private static final byte[] JSON_FIELD_PREFIX =
      "\"json\":".getBytes(java.nio.charset.StandardCharsets.US_ASCII);

  private static final VarHandle LONG_LE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  private static final int ASCII_SWAR_MIN_LEN = 16;

  /**
   * 10-op SWAR detector over 8 ISO-8859-1 bytes packed in a little-endian {@code long}. When
   * masked with {@code 0x8080808080808080L}, returns non-zero if and only if any byte is outside
   * printable ASCII ({@code < 0x20} or {@code >= 0x80}), or equals {@code '"'} ({@code 0x22}),
   * {@code '\\'} ({@code 0x5C}), or {@code '?'} ({@code 0x3F}, which also catches any character
   * {@code >= 0x100} or surrogate replaced by {@link StandardCharsets#ISO_8859_1}).
   *
   * <p>Because {@code w} itself is OR-ed in (catching all bytes with bit 7 set), every remaining
   * byte is in {@code 0x00..0x7F}, so the Mycroft {@code & ~x} masking terms are unnecessary.
   */
  private static long jsonAsciiUnsafeRaw(long w) {
    return w
        | (w - 0x2020202020202020L)
        | ((w ^ 0x2222222222222222L) - 0x0101010101010101L)
        | ((w ^ 0x5C5C5C5C5C5C5C5CL) - 0x0101010101010101L)
        | ((w ^ 0x3F3F3F3F3F3F3F3FL) - 0x0101010101010101L);
  }

  /**
   * Unsynchronized byte buffer with direct UTF-8 JSON writing helpers for standard BigQuery
   * TableRow graphs, bypassing Jackson Databind MapSerializer and GenericData.entrySet() overhead.
   */
  private static final class DirectJsonBuffer {
    // 256 sets x 4 ways = 1024 slots; Fibonacci mixing spreads sequential-suffix keys (e.g.
    // col_0/col_1, metric_a/metric_b) whose String.hashCode() differs only in low bits.
    private static final int KEY_CACHE_MASK = 1023;
    private static final int KEY_CACHE_SET_MASK = KEY_CACHE_MASK & ~3;
    final int maxBytes;
    final int maxReusableBytes;
    byte[] buf;
    int pos = 0;
    final String[] keyCacheKeys = new String[KEY_CACHE_MASK + 1];
    final byte[][] keyCacheVals = new byte[KEY_CACHE_MASK + 1][];

    DirectJsonBuffer() {
      this(INITIAL_BUFFER_SIZE, MAX_REUSABLE_BUFFER_SIZE, MAX_DIRECT_ENCODE_BYTES);
    }

    DirectJsonBuffer(int initialSize, int maxReusableBytes, int maxBytes) {
      this.buf = new byte[initialSize];
      this.maxReusableBytes = maxReusableBytes;
      this.maxBytes = maxBytes;
    }

    void reset() {
      pos = 0;
    }

    void resetAndShrinkIfNeeded() {
      pos = 0;
      if (buf.length > maxReusableBytes) {
        buf = new byte[INITIAL_BUFFER_SIZE];
      }
    }

    private boolean ensureCapacity(int additional) {
      if (additional <= buf.length - pos) {
        return true;
      }
      return grow(additional);
    }

    private boolean grow(int additional) {
      int needed = pos + additional;
      if (needed > maxBytes || needed < 0) {
        return false;
      }
      int newCap = Math.max(buf.length << 1, needed);
      if (newCap > maxBytes || newCap < 0) {
        newCap = maxBytes;
      }
      buf = Arrays.copyOf(buf, newCap);
      return true;
    }

    boolean writeByte(byte b) {
      if (pos >= buf.length && !ensureCapacity(1)) {
        return false;
      }
      buf[pos++] = b;
      return true;
    }

    boolean writeRawBytes(byte[] src) {
      if (!ensureCapacity(src.length)) {
        return false;
      }
      System.arraycopy(src, 0, buf, pos, src.length);
      pos += src.length;
      return true;
    }

    boolean writeAscii(String s) {
      int len = s.length();
      if (!ensureCapacity(len)) {
        return false;
      }
      byte[] b = buf;
      int p = pos;
      for (int i = 0; i < len; i++) {
        b[p++] = (byte) s.charAt(i);
      }
      pos = p;
      return true;
    }

    boolean writeLong(long v) {
      if (v == Long.MIN_VALUE) {
        return writeRawBytes(MIN_LONG_BYTES);
      }
      if (!ensureCapacity(20)) {
        return false;
      }
      byte[] b = buf;
      int p = pos;
      if (v < 0) {
        b[p++] = '-';
        v = -v;
      }
      if (v < 10) {
        b[p++] = (byte) ('0' + v);
        pos = p;
        return true;
      }
      int start = p;
      while (v > 0) {
        long q = v / 10;
        b[p++] = (byte) ('0' + (v - q * 10));
        v = q;
      }
      // Reverse digits in place.
      for (int lo = start, hi = p - 1; lo < hi; lo++, hi--) {
        byte tmp = b[lo];
        b[lo] = b[hi];
        b[hi] = tmp;
      }
      pos = p;
      return true;
    }

    boolean writeInt(int v) {
      if (v == Integer.MIN_VALUE) {
        return writeRawBytes(MIN_INT_BYTES);
      }
      return writeLong(v);
    }

    @SuppressWarnings("ReferenceEquality")
    boolean writeJsonKey(String key) {
      int slot0 = ((key.hashCode() * 0x9E3779B9) >>> 22) & KEY_CACHE_SET_MASK;
      String k0 = keyCacheKeys[slot0];
      if (key == k0) {
        byte[] src = keyCacheVals[slot0];
        int len = src.length;
        if (len > buf.length - pos && !grow(len)) {
          return false;
        }
        System.arraycopy(src, 0, buf, pos, len);
        pos += len;
        return true;
      }
      return writeJsonKeySlow(key, slot0, k0);
    }

    @SuppressWarnings("ReferenceEquality")
    private boolean writeJsonKeySlow(String key, int slot0, @Nullable String k0) {
      if (key.equals(k0)) {
        return writeRawBytes(keyCacheVals[slot0]);
      }
      for (int w = 1; w < 4; w++) {
        int slot = slot0 + w;
        String kw = keyCacheKeys[slot];
        if (kw == null) {
          break;
        }
        if (key == kw || key.equals(kw)) {
          return writeRawBytes(keyCacheVals[slot]);
        }
      }
      int start = pos;
      if (!writeJsonString(key) || !writeByte((byte) ':')) {
        return false;
      }
      int encodedLen = pos - start;
      if (encodedLen <= 128) {
        byte[] entry = new byte[encodedLen];
        System.arraycopy(buf, start, entry, 0, encodedLen);
        int target = -1;
        for (int w = 0; w < 4; w++) {
          if (keyCacheKeys[slot0 + w] == null) {
            target = slot0 + w;
            break;
          }
        }
        if (target < 0) {
          // 4-way FIFO/LRU shift so up to 4 colliding keys coexist without thrashing.
          keyCacheKeys[slot0 + 3] = keyCacheKeys[slot0 + 2];
          keyCacheVals[slot0 + 3] = keyCacheVals[slot0 + 2];
          keyCacheKeys[slot0 + 2] = keyCacheKeys[slot0 + 1];
          keyCacheVals[slot0 + 2] = keyCacheVals[slot0 + 1];
          keyCacheKeys[slot0 + 1] = k0;
          keyCacheVals[slot0 + 1] = keyCacheVals[slot0];
          target = slot0;
        }
        keyCacheKeys[target] = key;
        keyCacheVals[target] = entry;
      }
      return true;
    }

    boolean writeJsonString(String s) {
      int len = s.length();
      // Fast-path check: worst-case 6 bytes per char (unicode escape), or fallback for very long
      // strings.
      if (len > maxBytes / 6) {
        return false;
      }
      if (len >= ASCII_SWAR_MIN_LEN) {
        // ISO-8859-1 is a direct byte[] copy for JDK LATIN1 compact strings (skipping UTF-8's
        // hasNegatives scan) and replaces every char >= 0x100 (including surrogates) with '?'.
        byte[] src = s.getBytes(StandardCharsets.ISO_8859_1);
        int srcLen = src.length;
        if (!ensureCapacity(srcLen + 2)) {
          return false;
        }
        int startPos = pos;
        byte[] b = buf;
        int p = startPos + 1;
        int i = 0;
        int limit16 = srcLen - 15;
        while (i < limit16) {
          long w0 = (long) LONG_LE.get(src, i);
          long w1 = (long) LONG_LE.get(src, i + 8);
          if (((jsonAsciiUnsafeRaw(w0) | jsonAsciiUnsafeRaw(w1)) & 0x8080808080808080L) != 0L) {
            break;
          }
          LONG_LE.set(b, p + i, w0);
          LONG_LE.set(b, p + i + 8, w1);
          i += 16;
        }
        if (i <= srcLen - 8) {
          long w = (long) LONG_LE.get(src, i);
          if ((jsonAsciiUnsafeRaw(w) & 0x8080808080808080L) == 0L) {
            LONG_LE.set(b, p + i, w);
            i += 8;
          }
        }
        while (i < srcLen) {
          byte ch = src[i];
          // Signed byte check: ch < 0x20 catches both 0x00..0x1F and 0x80..0xFF.
          if (ch < 0x20 || ch == '"' || ch == '\\' || ch == '?') {
            break;
          }
          b[p + i] = ch;
          i++;
        }
        if (i == srcLen && srcLen == len) {
          b[startPos] = '"';
          b[p + srcLen] = '"';
          pos = p + srcLen + 1;
          return true;
        }
        // Bytes 0..i-1 precede the first '?' (and any non-ASCII/escape byte), so they map 1:1 to
        // s.charAt(0..i-1) and are already copied into b[startPos+1 .. startPos+i].
        b[startPos] = '"';
        pos = p + i;
        if (writeJsonStringCharsRemainder(s, len, i)) {
          return true;
        }
        pos = startPos;
        return false;
      }
      return writeJsonStringChars(s, len);
    }

    private boolean writeJsonStringChars(String s, int len) {
      if (!ensureCapacity(len + 2)) {
        return false;
      }
      byte[] b = buf;
      int p = pos;
      b[p++] = '"';
      int i = 0;
      byte[] safe = ASCII_SAFE;
      while (i < len) {
        char c = s.charAt(i);
        if (c < 128 && safe[c] != 0) {
          b[p++] = (byte) c;
          i++;
        } else {
          break;
        }
      }
      if (i == len) {
        b[p++] = '"';
        pos = p;
        return true;
      }
      pos = p;
      return writeJsonStringCharsRemainder(s, len, i);
    }

    private boolean writeJsonStringCharsRemainder(String s, int len, int i) {
      int remaining = len - i;
      if (!ensureCapacity(remaining * 6 + 1)) {
        return false;
      }
      byte[] b = buf;
      int p = pos;
      for (; i < len; i++) {
        char c = s.charAt(i);
        if (c >= 0x20 && c < 0x80 && c != '"' && c != '\\') {
          b[p++] = (byte) c;
        } else if (c == '"') {
          b[p++] = '\\';
          b[p++] = '"';
        } else if (c == '\\') {
          b[p++] = '\\';
          b[p++] = '\\';
        } else if (c < 0x20) {
          b[p++] = '\\';
          switch (c) {
            case '\b':
              b[p++] = 'b';
              break;
            case '\f':
              b[p++] = 'f';
              break;
            case '\n':
              b[p++] = 'n';
              break;
            case '\r':
              b[p++] = 'r';
              break;
            case '\t':
              b[p++] = 't';
              break;
            default:
              b[p++] = 'u';
              b[p++] = '0';
              b[p++] = '0';
              b[p++] = HEX_UPPER[(c >> 4) & 0xF];
              b[p++] = HEX_UPPER[c & 0xF];
              break;
          }
        } else if (c < 0x800) {
          b[p++] = (byte) (0xC0 | (c >> 6));
          b[p++] = (byte) (0x80 | (c & 0x3F));
        } else if (!Character.isSurrogate(c)) {
          b[p++] = (byte) (0xE0 | (c >> 12));
          b[p++] = (byte) (0x80 | ((c >> 6) & 0x3F));
          b[p++] = (byte) (0x80 | (c & 0x3F));
        } else if (Character.isHighSurrogate(c) && i + 1 < len) {
          char c2 = s.charAt(i + 1);
          if (!Character.isLowSurrogate(c2)) {
            return false;
          }
          i++;
          int cp = Character.toCodePoint(c, c2);
          b[p++] = (byte) (0xF0 | (cp >> 18));
          b[p++] = (byte) (0x80 | ((cp >> 12) & 0x3F));
          b[p++] = (byte) (0x80 | ((cp >> 6) & 0x3F));
          b[p++] = (byte) (0x80 | (cp & 0x3F));
        } else {
          // Unpaired surrogate: let Jackson handle identically.
          return false;
        }
      }
      b[p++] = '"';
      pos = p;
      return true;
    }

    boolean writeMap(Map<?, ?> map, int depth, boolean omitNullValues) {
      if (depth > MAX_DIRECT_DEPTH) {
        return false;
      }
      if (!writeByte((byte) '{')) {
        return false;
      }
      boolean first = true;
      if (map instanceof ArrayMap) {
        ArrayMap<?, ?> am = (ArrayMap<?, ?>) map;
        for (int i = 0, sz = am.size(); i < sz; i++) {
          Object k = am.getKey(i);
          if (!(k instanceof String)) {
            return false;
          }
          Object v = am.getValue(i);
          if (omitNullValues) {
            if (v == null) {
              continue;
            }
            if (Data.isNull(v)) {
              return false;
            }
          }
          if (!first && !writeByte((byte) ',')) {
            return false;
          }
          first = false;
          if (!writeJsonKey((String) k)) {
            return false;
          }
          if (!writeValue(v, depth + 1, omitNullValues)) {
            return false;
          }
        }
        return writeByte((byte) '}');
      }
      for (Map.Entry<?, ?> entry : map.entrySet()) {
        Object k = entry.getKey();
        if (!(k instanceof String)) {
          return false;
        }
        Object v = entry.getValue();
        if (omitNullValues) {
          if (v == null) {
            continue;
          }
          if (Data.isNull(v)) {
            return false;
          }
        }
        if (!first && !writeByte((byte) ',')) {
          return false;
        }
        first = false;
        if (!writeJsonKey((String) k)) {
          return false;
        }
        if (!writeValue(v, depth + 1, omitNullValues)) {
          return false;
        }
      }
      return writeByte((byte) '}');
    }

    boolean writeMap(Map<?, ?> map, int depth) {
      return writeMap(map, depth, false);
    }

    boolean writeValue(Object v, int depth) {
      return writeValue(v, depth, false);
    }

    boolean writeValue(Object v, int depth, boolean omitNullValues) {
      if (v == null) {
        return writeRawBytes(NULL_BYTES);
      }
      if (v instanceof String) {
        return writeJsonString((String) v);
      }
      if (v instanceof Integer) {
        return writeInt((Integer) v);
      }
      if (v instanceof Long) {
        return writeLong((Long) v);
      }
      if (v instanceof Boolean) {
        return writeRawBytes(((Boolean) v) ? TRUE_BYTES : FALSE_BYTES);
      }
      if (v instanceof Double) {
        double d = (Double) v;
        if (!Double.isFinite(d)) {
          return false;
        }
        // Jackson's Schubfach formatter (same as JDK 19+ Double.toString / USE_FAST_DOUBLE_WRITER)
        // is ~2x faster than JDK 17 FloatingDecimal while preserving exact round-trip semantics.
        return writeAscii(NumberOutput.toString(d, true));
      }
      if (v instanceof Float) {
        float f = (Float) v;
        if (!Float.isFinite(f)) {
          return false;
        }
        return writeAscii(NumberOutput.toString(f, true));
      }
      if (v instanceof TableRow) {
        TableRow tr = (TableRow) v;
        if (tr.getF() != null) {
          return false;
        }
        return writeMap(tr.getUnknownKeys(), depth, omitNullValues);
      }
      if (v instanceof Map) {
        if (v instanceof GenericData) {
          return false;
        }
        return writeMap((Map<?, ?>) v, depth, omitNullValues);
      }
      if (v instanceof List) {
        if (depth > MAX_DIRECT_DEPTH) {
          return false;
        }
        List<?> list = (List<?>) v;
        if (!writeByte((byte) '[')) {
          return false;
        }
        if (list instanceof RandomAccess) {
          int n = list.size();
          for (int i = 0; i < n; i++) {
            if (i > 0 && !writeByte((byte) ',')) {
              return false;
            }
            if (!writeValue(list.get(i), depth + 1, omitNullValues)) {
              return false;
            }
          }
        } else {
          boolean first = true;
          for (Object item : list) {
            if (!first && !writeByte((byte) ',')) {
              return false;
            }
            first = false;
            if (!writeValue(item, depth + 1, omitNullValues)) {
              return false;
            }
          }
        }
        return writeByte((byte) ']');
      }
      return false;
    }
  }

  private static final class ReusableByteArrayOutputStream extends ByteArrayOutputStream {
    ReusableByteArrayOutputStream() {
      super(INITIAL_BUFFER_SIZE);
    }

    byte[] getBuffer() {
      return this.buf;
    }

    void resetAndShrinkIfNeeded() {
      this.count = 0;
      if (this.buf.length > MAX_REUSABLE_BUFFER_SIZE) {
        this.buf = new byte[INITIAL_BUFFER_SIZE];
      }
    }
  }

  private static final class ByteCountingOutputStream extends OutputStream {
    long count;

    @Override
    public void write(int b) {
      count++;
    }

    @Override
    public void write(byte[] b, int off, int len) {
      count += len;
    }
  }

  private static final ThreadLocal<DirectJsonBuffer> DIRECT_ENCODE_BUFFER =
      ThreadLocal.withInitial(DirectJsonBuffer::new);
  private static final ThreadLocal<DirectJsonBuffer> DIRECT_INSERT_ALL_BUFFER =
      ThreadLocal.withInitial(() -> new DirectJsonBuffer(65536, 1024 * 1024, 4 * 1024 * 1024));

  /**
   * Encodes a {@link TableDataInsertAllRequest} payload directly into UTF-8 JSON bytes using {@link
   * DirectJsonBuffer}, bypassing {@code com.google.api.client.json.JsonGenerator.serialize}
   * reflection. Returns {@code null} if any row requires fallback serialization or exceeds 4 MiB.
   */
  static byte @Nullable [] tryEncodeInsertAllRequest(
      List<TableDataInsertAllRequest.Rows> rows,
      @Nullable Boolean skipInvalidRows,
      @Nullable Boolean ignoreUnknownValues) {
    DirectJsonBuffer b = DIRECT_INSERT_ALL_BUFFER.get();
    try {
      b.reset();
      if (!b.writeByte((byte) '{')) {
        return null;
      }
      boolean needComma = false;
      if (ignoreUnknownValues != null) {
        if (!b.writeRawBytes(INSERT_ALL_IGNORE_UNKNOWN_PREFIX)
            || !b.writeRawBytes(ignoreUnknownValues ? TRUE_BYTES : FALSE_BYTES)) {
          return null;
        }
        needComma = true;
      }
      if (needComma && !b.writeByte((byte) ',')) {
        return null;
      }
      if (!b.writeRawBytes(INSERT_ALL_ROWS_PREFIX)) {
        return null;
      }
      int n = rows.size();
      for (int i = 0; i < n; i++) {
        if (i > 0 && !b.writeByte((byte) ',')) {
          return null;
        }
        TableDataInsertAllRequest.Rows r = rows.get(i);
        if (r == null || !r.getUnknownKeys().isEmpty()) {
          return null;
        }
        if (!b.writeByte((byte) '{')) {
          return null;
        }
        boolean rowComma = false;
        String insertId = r.getInsertId();
        if (insertId != null) {
          if (!b.writeRawBytes(INSERT_ID_PREFIX) || !b.writeJsonString(insertId)) {
            return null;
          }
          rowComma = true;
        }
        Map<String, Object> json = r.getJson();
        if (json != null) {
          if (rowComma && !b.writeByte((byte) ',')) {
            return null;
          }
          if (!b.writeRawBytes(JSON_FIELD_PREFIX)) {
            return null;
          }
          byte[] rawJson =
              json instanceof LazyJsonMap
                  ? ((LazyJsonMap) json).rawJsonWithoutNullValues()
                  : null;
          if (rawJson != null) {
            if (!b.writeRawBytes(rawJson)) {
              return null;
            }
          } else if (!b.writeValue(json, 0, true)) {
            return null;
          }
        }
        if (!b.writeByte((byte) '}')) {
          return null;
        }
      }
      if (!b.writeByte((byte) ']')) {
        return null;
      }
      if (skipInvalidRows != null) {
        if (!b.writeByte((byte) ',')
            || !b.writeRawBytes(INSERT_ALL_SKIP_INVALID_PREFIX)
            || !b.writeRawBytes(skipInvalidRows ? TRUE_BYTES : FALSE_BYTES)) {
          return null;
        }
      }
      if (!b.writeByte((byte) '}')) {
        return null;
      }
      return Arrays.copyOf(b.buf, b.pos);
    } finally {
      b.resetAndShrinkIfNeeded();
    }
  }

  private static final ThreadLocal<ReusableByteArrayOutputStream> ENCODE_BUFFER =
      ThreadLocal.withInitial(ReusableByteArrayOutputStream::new);
  private static final ThreadLocal<byte[]> DECODE_BUFFER =
      ThreadLocal.withInitial(() -> new byte[INITIAL_BUFFER_SIZE]);

  public static TableRowJsonCoder of() {
    return INSTANCE;
  }

  @Override
  public void encode(TableRow value, OutputStream outStream) throws IOException {
    encode(value, outStream, Context.NESTED);
  }

  /**
   * Lazily-parsed {@link Map} backing {@link TableRow#getUnknownKeys()} for rows decoded via {@link
   * #decodeLazy(InputStream)} (used by {@link TableRowInfoCoder} on the streaming-insert shuffle
   * boundary). Keeps the exact UTF-8 JSON object bytes so {@link #encode}, {@link
   * #getEncodedElementByteSize}, and {@link #tryEncodeInsertAllRequest} can forward them verbatim
   * without running Jackson decode or JSON re-encoding. Any map inspection or mutation parses into
   * a {@link LinkedHashMap} and clears {@code rawJson} so callers can never observe stale bytes
   * (including via in-place mutation of nested maps/lists).
   */
  public static final class LazyJsonMap extends AbstractMap<String, Object> {
    private volatile byte @Nullable [] rawJson;
    private final boolean mayContainNullValue;
    private volatile @Nullable LinkedHashMap<String, Object> delegate;

    /** Public no-arg constructor required by {@link Data#clone} via {@code Types.newInstance}. */
    public LazyJsonMap() {
      this.rawJson = null;
      this.mayContainNullValue = false;
      this.delegate = new LinkedHashMap<>();
    }

    LazyJsonMap(byte[] rawJson, boolean mayContainNullValue) {
      this.rawJson = rawJson;
      this.mayContainNullValue = mayContainNullValue;
      this.delegate = null;
    }

    byte @Nullable [] rawJson() {
      return rawJson;
    }

    byte @Nullable [] rawJsonWithoutNullValues() {
      return mayContainNullValue ? null : rawJson;
    }

    private LinkedHashMap<String, Object> materialize() {
      LinkedHashMap<String, Object> d = delegate;
      if (d != null) {
        return d;
      }
      synchronized (this) {
        d = delegate;
        if (d != null) {
          return d;
        }
        byte[] raw = rawJson;
        if (raw == null) {
          d = new LinkedHashMap<>();
        } else {
          try {
            LinkedHashMap<String, Object> parsed =
                NO_CLOSE_MAP_READER.readValue(raw, 0, raw.length);
            d = parsed != null ? parsed : new LinkedHashMap<>();
          } catch (IOException e) {
            throw new UncheckedIOException("Failed to lazily parse TableRow JSON", e);
          }
        }
        this.rawJson = null;
        this.delegate = d;
        return d;
      }
    }

    @Override
    public Set<Entry<String, Object>> entrySet() {
      return materialize().entrySet();
    }

    @Override
    public @Nullable Object get(Object key) {
      return materialize().get(key);
    }

    @Override
    public boolean containsKey(Object key) {
      return materialize().containsKey(key);
    }

    @Override
    public @Nullable Object put(String key, Object value) {
      return materialize().put(key, value);
    }

    @Override
    public @Nullable Object remove(Object key) {
      return materialize().remove(key);
    }

    @Override
    public void clear() {
      materialize().clear();
    }

    @Override
    public int size() {
      return materialize().size();
    }

    @Override
    public boolean isEmpty() {
      return materialize().isEmpty();
    }
  }

  /**
   * Returns the unparsed UTF-8 JSON object bytes backing {@code value} if it was decoded lazily and
   * has not been inspected or mutated, or {@code null} otherwise.
   */
  static byte @Nullable [] rawJsonBytes(@Nullable TableRow value) {
    if (value == null || value.getF() != null) {
      return null;
    }
    Map<String, Object> unknown = value.getUnknownKeys();
    return unknown instanceof LazyJsonMap ? ((LazyJsonMap) unknown).rawJson() : null;
  }

  /**
   * Decodes a {@link Context#NESTED} {@link TableRow} without parsing the JSON object unless the
   * payload is non-object or may contain {@link TableRow}'s {@code "f"} field.
   */
  static TableRow decodeLazy(InputStream inStream) throws IOException {
    int len;
    try {
      len = VarInt.decodeInt(inStream);
    } catch (EOFException e) {
      throw new CoderException(e);
    }
    if (len < 0) {
      throw new CoderException("Invalid encoded length: " + len);
    }
    byte[] raw = new byte[len];
    try {
      ByteStreams.readFully(inStream, raw, 0, len);
    } catch (EOFException e) {
      throw new CoderException(e);
    }
    if (len < 2 || raw[0] != '{' || raw[len - 1] != '}') {
      return mapToTableRow(NO_CLOSE_MAP_READER.readValue(raw, 0, len));
    }
    boolean mayContainNullValue = false;
    for (int i = 1; i < len - 1; i++) {
      byte c = raw[i];
      if (c == ':') {
        byte next = raw[i + 1];
        if (next == 'n' || (next & 0xFF) <= ' ') {
          mayContainNullValue = true;
        }
      } else if (c == 'f' && raw[i - 1] == '"' && raw[i + 1] == '"') {
        // Conservative: could be TableRow's @Key("f") field; decode eagerly.
        return mapToTableRow(NO_CLOSE_MAP_READER.readValue(raw, 0, len));
      } else if (c == 'u' && raw[i - 1] == '\\') {
        // Conservative: a unicode-escaped key could decode to "f".
        return mapToTableRow(NO_CLOSE_MAP_READER.readValue(raw, 0, len));
      }
    }
    TableRow row = new TableRow();
    row.setUnknownKeys(new LazyJsonMap(raw, mayContainNullValue));
    return row;
  }

  private static boolean tryEncodeDirect(DirectJsonBuffer directBuf, TableRow value) {
    directBuf.reset();
    if (value == null) {
      return directBuf.writeRawBytes(NULL_BYTES);
    }
    if (value.getF() != null) {
      return false;
    }
    return directBuf.writeMap(value.getUnknownKeys(), 0);
  }

  /**
   * Encodes {@code value} as UTF-8 JSON followed by {@code '\n'} in a single {@code
   * outStream.write} call when possible (used by {@link TableRowWriter} for batch load files).
   */
  void encodeWithNewline(TableRow value, OutputStream outStream) throws IOException {
    byte[] raw = rawJsonBytes(value);
    if (raw != null) {
      outStream.write(raw);
      outStream.write('\n');
      return;
    }
    DirectJsonBuffer directBuf = DIRECT_ENCODE_BUFFER.get();
    try {
      if (tryEncodeDirect(directBuf, value) && directBuf.writeByte((byte) '\n')) {
        outStream.write(directBuf.buf, 0, directBuf.pos);
        return;
      }
    } finally {
      directBuf.resetAndShrinkIfNeeded();
    }
    Object target = (value != null && value.getF() == null) ? value.getUnknownKeys() : value;
    NO_CLOSE_WRITER.writeValue(outStream, target);
    outStream.write('\n');
  }

  @Override
  public void encode(TableRow value, OutputStream outStream, Context context) throws IOException {
    byte[] raw = rawJsonBytes(value);
    if (raw != null) {
      if (!context.isWholeStream) {
        VarInt.encode(raw.length, outStream);
      }
      outStream.write(raw);
      return;
    }
    DirectJsonBuffer directBuf = DIRECT_ENCODE_BUFFER.get();
    try {
      if (tryEncodeDirect(directBuf, value)) {
        int len = directBuf.pos;
        if (!context.isWholeStream) {
          VarInt.encode(len, outStream);
        }
        outStream.write(directBuf.buf, 0, len);
        return;
      }
    } finally {
      directBuf.resetAndShrinkIfNeeded();
    }

    Object target = (value != null && value.getF() == null) ? value.getUnknownKeys() : value;
    if (context.isWholeStream) {
      NO_CLOSE_WRITER.writeValue(outStream, target);
    } else {
      ReusableByteArrayOutputStream buf = ENCODE_BUFFER.get();
      buf.reset();
      try {
        NO_CLOSE_WRITER.writeValue(buf, target);
        int len = buf.size();
        VarInt.encode(len, outStream);
        outStream.write(buf.getBuffer(), 0, len);
      } finally {
        buf.resetAndShrinkIfNeeded();
      }
    }
  }

  @Override
  public TableRow decode(InputStream inStream) throws IOException {
    return decode(inStream, Context.NESTED);
  }

  @Override
  public TableRow decode(InputStream inStream, Context context) throws IOException {
    if (context.isWholeStream) {
      return mapToTableRow(NO_CLOSE_MAP_READER.readValue(inStream));
    } else {
      int len;
      try {
        len = VarInt.decodeInt(inStream);
      } catch (EOFException e) {
        throw new CoderException(e);
      }
      if (len < 0) {
        throw new CoderException("Invalid encoded length: " + len);
      }
      byte[] buf;
      if (len <= MAX_REUSABLE_BUFFER_SIZE) {
        buf = DECODE_BUFFER.get();
        if (buf.length < len) {
          buf = new byte[Math.min(MAX_REUSABLE_BUFFER_SIZE, Integer.highestOneBit(len) << 1)];
          DECODE_BUFFER.set(buf);
        }
      } else {
        buf = new byte[len];
      }
      try {
        ByteStreams.readFully(inStream, buf, 0, len);
      } catch (EOFException e) {
        throw new CoderException(e);
      }
      return mapToTableRow(NO_CLOSE_MAP_READER.readValue(buf, 0, len));
    }
  }

  private static TableRow mapToTableRow(java.util.LinkedHashMap<String, Object> map) {
    if (map == null) {
      return null;
    }
    if (map.containsKey("f")) {
      return MAPPER.convertValue(map, TableRow.class);
    }
    TableRow row = new TableRow();
    row.setUnknownKeys(map);
    return row;
  }

  @Override
  public long getEncodedElementByteSize(TableRow value) throws Exception {
    byte[] raw = rawJsonBytes(value);
    if (raw != null) {
      return (long) VarInt.getLength(raw.length) + raw.length;
    }
    DirectJsonBuffer directBuf = DIRECT_ENCODE_BUFFER.get();
    try {
      if (tryEncodeDirect(directBuf, value)) {
        long size = directBuf.pos;
        return (long) VarInt.getLength(size) + size;
      }
    } finally {
      directBuf.resetAndShrinkIfNeeded();
    }
    ByteCountingOutputStream countingOut = new ByteCountingOutputStream();
    Object target = (value != null && value.getF() == null) ? value.getUnknownKeys() : value;
    NO_CLOSE_WRITER.writeValue(countingOut, target);
    long size = countingOut.count;
    return (long) VarInt.getLength(size) + size;
  }

  /////////////////////////////////////////////////////////////////////////////

  // FAIL_ON_EMPTY_BEANS is disabled in order to handle null values in
  // TableRow.
  private static final ObjectMapper MAPPER;
  private static final ObjectWriter NO_CLOSE_WRITER;
  private static final ObjectReader NO_CLOSE_MAP_READER;
  private static final TableRowJsonCoder INSTANCE;
  private static final TypeDescriptor<TableRow> TYPE_DESCRIPTOR;

  static {
    MAPPER =
        new ObjectMapper(RowJsonUtils.createJsonFactory(RowJsonUtils.MAX_STRING_LENGTH))
            .registerModule(new JavaTimeModule())
            .registerModule(new JodaModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .disable(SerializationFeature.FAIL_ON_EMPTY_BEANS);
    NO_CLOSE_WRITER =
        MAPPER
            .writer()
            .without(JsonGenerator.Feature.AUTO_CLOSE_TARGET)
            .with(StreamWriteFeature.USE_FAST_DOUBLE_WRITER);
    NO_CLOSE_MAP_READER =
        MAPPER
            .readerFor(java.util.LinkedHashMap.class)
            .without(JsonParser.Feature.AUTO_CLOSE_SOURCE)
            .with(StreamReadFeature.USE_FAST_DOUBLE_PARSER);
    INSTANCE = new TableRowJsonCoder();
    TYPE_DESCRIPTOR = new TypeDescriptor<TableRow>() {};
  }

  private TableRowJsonCoder() {}

  /**
   * {@inheritDoc}
   *
   * @throws NonDeterministicException always. A {@link TableRow} can hold arbitrary {@link Object}
   *     instances, which makes the encoding non-deterministic.
   */
  @Override
  public void verifyDeterministic() throws NonDeterministicException {
    throw new NonDeterministicException(
        this, "TableCell can hold arbitrary instances, which may be non-deterministic.");
  }

  @Override
  public TypeDescriptor<TableRow> getEncodedTypeDescriptor() {
    return TYPE_DESCRIPTOR;
  }
}
