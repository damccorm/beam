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
package org.apache.beam.sdk.extensions.avro.io;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericEnumSymbol;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.Encoder;
import org.apache.avro.util.Utf8;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Schema-compiled {@link GenericDatumWriter} that encodes records directly into a thread-local
 * unsynchronized byte buffer and emits a single {@link Encoder#writeFixed(byte[], int, int)} call
 * per record when writing to a {@link BinaryEncoder}.
 *
 * <p>This eliminates both per-field {@link GenericDatumWriter} schema/union reflection and {@code
 * DataFileWriter}'s per-field synchronized {@code ByteArrayOutputStream.write} overhead. Schemas
 * with active logical-type conversions, non-nullable unions, or recursion automatically fall back
 * to {@link GenericDatumWriter}.
 */
public class FastGenericDatumWriter<T> extends GenericDatumWriter<T> {

  private static final int MAX_DEPTH = 64;
  private static final int MAX_DIRECT_RECORD_BYTES = 1024 * 1024;
  private static final int INITIAL_BUF_SIZE = 16 * 1024;

  private static final int K_NULL = 0;
  private static final int K_BOOLEAN = 1;
  private static final int K_INT = 2;
  private static final int K_LONG = 3;
  private static final int K_FLOAT = 4;
  private static final int K_DOUBLE = 5;
  private static final int K_STRING = 6;
  private static final int K_BYTES = 7;
  private static final int K_FIXED = 8;
  private static final int K_ENUM = 9;
  private static final int K_ARRAY = 10;
  private static final int K_MAP = 11;
  private static final int K_RECORD = 12;
  private static final int K_OPT_NULL_FIRST = 13; // ["null", T]
  private static final int K_OPT_NULL_SECOND = 14; // [T, "null"]
  // Flattened nullable primitive opcodes to eliminate recursive encodeNode calls.
  private static final int K_OPT1_BOOLEAN = 15;
  private static final int K_OPT1_INT = 16;
  private static final int K_OPT1_LONG = 17;
  private static final int K_OPT1_FLOAT = 18;
  private static final int K_OPT1_DOUBLE = 19;
  private static final int K_OPT1_STRING = 20;
  private static final int K_OPT1_BYTES = 21;
  private static final int K_OPT2_BOOLEAN = 22;
  private static final int K_OPT2_INT = 23;
  private static final int K_OPT2_LONG = 24;
  private static final int K_OPT2_FLOAT = 25;
  private static final int K_OPT2_DOUBLE = 26;
  private static final int K_OPT2_STRING = 27;
  private static final int K_OPT2_BYTES = 28;

  static final class NodeSpec {
    final int kind;
    final @Nullable NodeSpec child;
    final @Nullable NodeSpec[] fields;
    final int fixedSize;
    final @Nullable Map<String, Integer> enumOrdinals;

    NodeSpec(
        int kind,
        @Nullable NodeSpec child,
        @Nullable NodeSpec[] fields,
        int fixedSize,
        @Nullable Map<String, Integer> enumOrdinals) {
      this.kind = kind;
      this.child = child;
      this.fields = fields;
      this.fixedSize = fixedSize;
      this.enumOrdinals = enumOrdinals;
    }
  }

  static final class FastAvroBuffer {
    byte[] bytes;
    int pos = 0;
    private final int maxBytes;

    FastAvroBuffer() {
      this(INITIAL_BUF_SIZE, MAX_DIRECT_RECORD_BYTES);
    }

    FastAvroBuffer(int initialCap, int maxBytes) {
      this.bytes = new byte[initialCap];
      this.maxBytes = maxBytes;
    }

    void reset() {
      pos = 0;
    }

    boolean ensure(int need) {
      int req = pos + need;
      if (req <= bytes.length) {
        return true;
      }
      if (req > maxBytes || req < 0) {
        return false;
      }
      int newCap = bytes.length << 1;
      while (newCap < req && newCap > 0) {
        newCap <<= 1;
      }
      if (newCap <= 0 || newCap > maxBytes) {
        newCap = maxBytes;
      }
      byte[] next = new byte[newCap];
      System.arraycopy(bytes, 0, next, 0, pos);
      bytes = next;
      return true;
    }

    boolean writeByte(int b) {
      int p = pos;
      byte[] arr = bytes;
      if (p < arr.length) {
        arr[p] = (byte) b;
        pos = p + 1;
        return true;
      }
      if (!ensure(1)) {
        return false;
      }
      bytes[pos++] = (byte) b;
      return true;
    }

    boolean writeVarint(long n) {
      long u = (n << 1) ^ (n >> 63);
      int p = pos;
      byte[] b = bytes;
      if (p + 10 > b.length) {
        if (!ensure(10)) {
          return false;
        }
        b = bytes;
      }
      if ((u & ~0x7FL) == 0L) {
        b[p] = (byte) u;
        pos = p + 1;
        return true;
      }
      while ((u & ~0x7FL) != 0L) {
        b[p++] = (byte) (((int) u & 0x7F) | 0x80);
        u >>>= 7;
      }
      b[p++] = (byte) u;
      pos = p;
      return true;
    }

    boolean writeFloat(float v) {
      int bits = Float.floatToRawIntBits(v);
      int p = pos;
      byte[] b = bytes;
      if (p + 4 > b.length) {
        if (!ensure(4)) {
          return false;
        }
        b = bytes;
      }
      b[p] = (byte) bits;
      b[p + 1] = (byte) (bits >>> 8);
      b[p + 2] = (byte) (bits >>> 16);
      b[p + 3] = (byte) (bits >>> 24);
      pos = p + 4;
      return true;
    }

    boolean writeDouble(double v) {
      long bits = Double.doubleToRawLongBits(v);
      int p = pos;
      byte[] b = bytes;
      if (p + 8 > b.length) {
        if (!ensure(8)) {
          return false;
        }
        b = bytes;
      }
      b[p] = (byte) bits;
      b[p + 1] = (byte) (bits >>> 8);
      b[p + 2] = (byte) (bits >>> 16);
      b[p + 3] = (byte) (bits >>> 24);
      b[p + 4] = (byte) (bits >>> 32);
      b[p + 5] = (byte) (bits >>> 40);
      b[p + 6] = (byte) (bits >>> 48);
      b[p + 7] = (byte) (bits >>> 56);
      pos = p + 8;
      return true;
    }

    boolean writeRaw(byte[] src, int off, int len) {
      if (len > 0) {
        int p = pos;
        byte[] b = bytes;
        if (p + len > b.length) {
          if (!ensure(len)) {
            return false;
          }
          b = bytes;
        }
        System.arraycopy(src, off, b, p, len);
        pos = p + len;
      }
      return true;
    }

    boolean writeString(@Nullable Object v) {
      if (v instanceof Utf8) {
        Utf8 u = (Utf8) v;
        int len = u.getByteLength();
        int p = pos;
        byte[] b = bytes;
        int need = len + 10;
        if (p + need > b.length) {
          if (!ensure(need)) {
            return false;
          }
          b = bytes;
        }
        long z = ((long) len) << 1;
        if ((z & ~0x7FL) == 0L) {
          b[p++] = (byte) z;
        } else {
          while ((z & ~0x7FL) != 0L) {
            b[p++] = (byte) (((int) z & 0x7F) | 0x80);
            z >>>= 7;
          }
          b[p++] = (byte) z;
        }
        if (len > 0) {
          System.arraycopy(u.getBytes(), 0, b, p, len);
          p += len;
        }
        pos = p;
        return true;
      }
      if (v instanceof String) {
        String s = (String) v;
        int len = s.length();
        // For longer strings, JDK's vectorized String.getBytes(UTF_8) beats a char-by-char loop.
        if (len > 64) {
          byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
          return writeVarint(utf8.length) && writeRaw(utf8, 0, utf8.length);
        }
        // Fast path for short ASCII strings (avoids getBytes(UTF_8) allocation).
        int savedPos = pos;
        int p = savedPos;
        byte[] b = bytes;
        int need = len + 10;
        if (p + need > b.length) {
          if (!ensure(need)) {
            return false;
          }
          b = bytes;
        }
        long z = ((long) len) << 1;
        if ((z & ~0x7FL) == 0L) {
          b[p++] = (byte) z;
        } else {
          while ((z & ~0x7FL) != 0L) {
            b[p++] = (byte) (((int) z & 0x7F) | 0x80);
            z >>>= 7;
          }
          b[p++] = (byte) z;
        }
        for (int i = 0; i < len; i++) {
          char c = s.charAt(i);
          if (c < 0x80) {
            b[p++] = (byte) c;
          } else {
            // Non-ASCII: rewind and encode exact UTF-8.
            pos = savedPos;
            byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
            return writeVarint(utf8.length) && writeRaw(utf8, 0, utf8.length);
          }
        }
        pos = p;
        return true;
      }
      return false;
    }

    boolean writeBytes(@Nullable Object v) {
      if (!(v instanceof ByteBuffer)) {
        return false;
      }
      ByteBuffer bb = (ByteBuffer) v;
      int rem = bb.remaining();
      if (!writeVarint(rem)) {
        return false;
      }
      if (rem == 0) {
        return true;
      }
      if (!ensure(rem)) {
        return false;
      }
      if (bb.hasArray()) {
        System.arraycopy(bb.array(), bb.arrayOffset() + bb.position(), bytes, pos, rem);
        pos += rem;
      } else {
        ByteBuffer dup = bb.duplicate();
        dup.get(bytes, pos, rem);
        pos += rem;
      }
      return true;
    }
  }

  private static final ThreadLocal<FastAvroBuffer> TL_BUF =
      ThreadLocal.withInitial(FastAvroBuffer::new);

  private transient @Nullable NodeSpec compiledSpec;

  public FastGenericDatumWriter() {
    super();
  }

  public FastGenericDatumWriter(Schema root) {
    super(root);
    this.compiledSpec = compile(root, getData());
  }

  public FastGenericDatumWriter(Schema root, GenericData data) {
    super(root, data);
    this.compiledSpec = compile(root, data);
  }

  @Override
  public void setSchema(Schema root) {
    super.setSchema(root);
    this.compiledSpec = root == null ? null : compile(root, getData());
  }

  @Nullable NodeSpec getCompiledSpec() {
    return compiledSpec;
  }

  static @Nullable NodeSpec compile(Schema schema, GenericData data) {
    return compileNode(schema, data, new HashSet<>(), 0);
  }

  private static @Nullable NodeSpec compileNode(
      Schema s, GenericData data, Set<String> activeRecords, int depth) {
    if (depth > MAX_DEPTH) {
      return null;
    }
    if (s.getLogicalType() != null && data.getConversionFor(s.getLogicalType()) != null) {
      return null;
    }
    switch (s.getType()) {
      case NULL:
        return new NodeSpec(K_NULL, null, null, 0, null);
      case BOOLEAN:
        return new NodeSpec(K_BOOLEAN, null, null, 0, null);
      case INT:
        return new NodeSpec(K_INT, null, null, 0, null);
      case LONG:
        return new NodeSpec(K_LONG, null, null, 0, null);
      case FLOAT:
        return new NodeSpec(K_FLOAT, null, null, 0, null);
      case DOUBLE:
        return new NodeSpec(K_DOUBLE, null, null, 0, null);
      case STRING:
        return new NodeSpec(K_STRING, null, null, 0, null);
      case BYTES:
        return new NodeSpec(K_BYTES, null, null, 0, null);
      case FIXED:
        return new NodeSpec(K_FIXED, null, null, s.getFixedSize(), null);
      case ENUM:
        List<String> syms = s.getEnumSymbols();
        Map<String, Integer> ordMap = new HashMap<>(syms.size() * 2);
        for (int i = 0; i < syms.size(); i++) {
          ordMap.put(syms.get(i), i);
        }
        return new NodeSpec(K_ENUM, null, null, 0, ordMap);
      case ARRAY:
        NodeSpec elem = compileNode(s.getElementType(), data, activeRecords, depth + 1);
        return elem == null ? null : new NodeSpec(K_ARRAY, elem, null, 0, null);
      case MAP:
        NodeSpec val = compileNode(s.getValueType(), data, activeRecords, depth + 1);
        return val == null ? null : new NodeSpec(K_MAP, val, null, 0, null);
      case UNION:
        List<Schema> branches = s.getTypes();
        if (branches.size() == 2) {
          Schema b0 = branches.get(0);
          Schema b1 = branches.get(1);
          if (b0.getType() == Schema.Type.NULL && b1.getType() != Schema.Type.NULL) {
            NodeSpec sub = compileNode(b1, data, activeRecords, depth + 1);
            if (sub == null) {
              return null;
            }
            int flatKind = flattenOptKind(sub.kind, true);
            if (flatKind != -1) {
              return new NodeSpec(flatKind, null, null, 0, null);
            }
            return new NodeSpec(K_OPT_NULL_FIRST, sub, null, 0, null);
          } else if (b1.getType() == Schema.Type.NULL && b0.getType() != Schema.Type.NULL) {
            NodeSpec sub = compileNode(b0, data, activeRecords, depth + 1);
            if (sub == null) {
              return null;
            }
            int flatKind = flattenOptKind(sub.kind, false);
            if (flatKind != -1) {
              return new NodeSpec(flatKind, null, null, 0, null);
            }
            return new NodeSpec(K_OPT_NULL_SECOND, sub, null, 0, null);
          }
        }
        return null;
      case RECORD:
        String fullName = s.getFullName();
        if (!activeRecords.add(fullName)) {
          return null;
        }
        try {
          List<Schema.Field> schemaFields = s.getFields();
          NodeSpec[] compiledFields = new NodeSpec[schemaFields.size()];
          for (int i = 0; i < schemaFields.size(); i++) {
            NodeSpec fs = compileNode(schemaFields.get(i).schema(), data, activeRecords, depth + 1);
            if (fs == null) {
              return null;
            }
            compiledFields[i] = fs;
          }
          return new NodeSpec(K_RECORD, null, compiledFields, 0, null);
        } finally {
          activeRecords.remove(fullName);
        }
      default:
        return null;
    }
  }

  private static int flattenOptKind(int childKind, boolean nullFirst) {
    switch (childKind) {
      case K_BOOLEAN:
        return nullFirst ? K_OPT1_BOOLEAN : K_OPT2_BOOLEAN;
      case K_INT:
        return nullFirst ? K_OPT1_INT : K_OPT2_INT;
      case K_LONG:
        return nullFirst ? K_OPT1_LONG : K_OPT2_LONG;
      case K_FLOAT:
        return nullFirst ? K_OPT1_FLOAT : K_OPT2_FLOAT;
      case K_DOUBLE:
        return nullFirst ? K_OPT1_DOUBLE : K_OPT2_DOUBLE;
      case K_STRING:
        return nullFirst ? K_OPT1_STRING : K_OPT2_STRING;
      case K_BYTES:
        return nullFirst ? K_OPT1_BYTES : K_OPT2_BYTES;
      default:
        return -1;
    }
  }

  private static boolean encodeField(FastAvroBuffer buf, NodeSpec spec, @Nullable Object v) {
    switch (spec.kind) {
      case K_STRING:
        return buf.writeString(v);
      case K_LONG:
        return (v instanceof Long) && buf.writeVarint((Long) v);
      case K_INT:
        return (v instanceof Integer) && buf.writeVarint((Integer) v);
      case K_DOUBLE:
        return (v instanceof Double) && buf.writeDouble((Double) v);
      case K_FLOAT:
        return (v instanceof Float) && buf.writeFloat((Float) v);
      case K_BOOLEAN:
        return (v instanceof Boolean) && buf.writeByte(((Boolean) v) ? 1 : 0);
      case K_BYTES:
        return buf.writeBytes(v);
      case K_OPT1_STRING:
        return v == null ? buf.writeByte(0) : (buf.writeByte(2) && buf.writeString(v));
      case K_OPT1_LONG:
        return v == null
            ? buf.writeByte(0)
            : ((v instanceof Long) && buf.writeByte(2) && buf.writeVarint((Long) v));
      case K_OPT1_INT:
        return v == null
            ? buf.writeByte(0)
            : ((v instanceof Integer) && buf.writeByte(2) && buf.writeVarint((Integer) v));
      case K_OPT1_DOUBLE:
        return v == null
            ? buf.writeByte(0)
            : ((v instanceof Double) && buf.writeByte(2) && buf.writeDouble((Double) v));
      case K_OPT1_FLOAT:
        return v == null
            ? buf.writeByte(0)
            : ((v instanceof Float) && buf.writeByte(2) && buf.writeFloat((Float) v));
      case K_OPT1_BOOLEAN:
        return v == null
            ? buf.writeByte(0)
            : ((v instanceof Boolean) && buf.writeByte(2) && buf.writeByte(((Boolean) v) ? 1 : 0));
      case K_OPT1_BYTES:
        return v == null ? buf.writeByte(0) : (buf.writeByte(2) && buf.writeBytes(v));
      case K_OPT2_STRING:
        return v == null ? buf.writeByte(2) : (buf.writeByte(0) && buf.writeString(v));
      case K_OPT2_LONG:
        return v == null
            ? buf.writeByte(2)
            : ((v instanceof Long) && buf.writeByte(0) && buf.writeVarint((Long) v));
      case K_OPT2_INT:
        return v == null
            ? buf.writeByte(2)
            : ((v instanceof Integer) && buf.writeByte(0) && buf.writeVarint((Integer) v));
      case K_OPT2_DOUBLE:
        return v == null
            ? buf.writeByte(2)
            : ((v instanceof Double) && buf.writeByte(0) && buf.writeDouble((Double) v));
      case K_OPT2_FLOAT:
        return v == null
            ? buf.writeByte(2)
            : ((v instanceof Float) && buf.writeByte(0) && buf.writeFloat((Float) v));
      case K_OPT2_BOOLEAN:
        return v == null
            ? buf.writeByte(2)
            : ((v instanceof Boolean) && buf.writeByte(0) && buf.writeByte(((Boolean) v) ? 1 : 0));
      case K_OPT2_BYTES:
        return v == null ? buf.writeByte(2) : (buf.writeByte(0) && buf.writeBytes(v));
      default:
        return encodeComplexNode(buf, spec, v);
    }
  }

  private static boolean encodeRecord(FastAvroBuffer buf, NodeSpec spec, @Nullable Object v) {
    if (v instanceof IndexedRecord) {
      IndexedRecord rec = (IndexedRecord) v;
      NodeSpec[] fields = spec.fields;
      for (int i = 0; i < fields.length; i++) {
        if (!encodeField(buf, fields[i], rec.get(i))) {
          return false;
        }
      }
      return true;
    }
    return false;
  }

  static boolean encodeNode(FastAvroBuffer buf, NodeSpec spec, @Nullable Object v) {
    if (spec.kind == K_RECORD) {
      return encodeRecord(buf, spec, v);
    }
    return encodeField(buf, spec, v);
  }

  private static boolean encodeComplexNode(FastAvroBuffer buf, NodeSpec spec, @Nullable Object v) {
    switch (spec.kind) {
      case K_OPT_NULL_FIRST:
        if (v == null) {
          return buf.writeByte(0);
        }
        return buf.writeByte(2) && encodeNode(buf, spec.child, v);
      case K_OPT_NULL_SECOND:
        if (v == null) {
          return buf.writeByte(2);
        }
        return buf.writeByte(0) && encodeNode(buf, spec.child, v);
      case K_NULL:
        return v == null;
      case K_FIXED:
        if (v instanceof GenericFixed) {
          byte[] fb = ((GenericFixed) v).bytes();
          if (fb.length == spec.fixedSize) {
            return buf.writeRaw(fb, 0, spec.fixedSize);
          }
        }
        return false;
      case K_ENUM:
        if (v instanceof GenericEnumSymbol || v instanceof Enum) {
          Integer ord = spec.enumOrdinals.get(v.toString());
          if (ord != null) {
            return buf.writeVarint(ord);
          }
        }
        return false;
      case K_ARRAY:
        if (v instanceof List) {
          List<?> list = (List<?>) v;
          int n = list.size();
          if (n > 0) {
            if (!buf.writeVarint(n)) {
              return false;
            }
            NodeSpec child = spec.child;
            int ck = child.kind;
            if (ck == K_STRING) {
              for (int i = 0; i < n; i++) {
                if (!buf.writeString(list.get(i))) {
                  return false;
                }
              }
            } else if (ck == K_LONG) {
              for (int i = 0; i < n; i++) {
                Object elem = list.get(i);
                if (!(elem instanceof Long) || !buf.writeVarint((Long) elem)) {
                  return false;
                }
              }
            } else if (ck == K_DOUBLE) {
              for (int i = 0; i < n; i++) {
                Object elem = list.get(i);
                if (!(elem instanceof Double) || !buf.writeDouble((Double) elem)) {
                  return false;
                }
              }
            } else {
              for (int i = 0; i < n; i++) {
                if (!encodeNode(buf, child, list.get(i))) {
                  return false;
                }
              }
            }
          }
          return buf.writeByte(0);
        }
        if (v instanceof Collection) {
          Collection<?> col = (Collection<?>) v;
          int n = col.size();
          if (n > 0) {
            if (!buf.writeVarint(n)) {
              return false;
            }
            NodeSpec child = spec.child;
            for (Object item : col) {
              if (!encodeNode(buf, child, item)) {
                return false;
              }
            }
          }
          return buf.writeByte(0);
        }
        return false;
      case K_MAP:
        if (v instanceof Map) {
          Map<?, ?> map = (Map<?, ?>) v;
          int n = map.size();
          if (n > 0) {
            if (!buf.writeVarint(n)) {
              return false;
            }
            NodeSpec child = spec.child;
            for (Map.Entry<?, ?> entry : map.entrySet()) {
              if (!buf.writeString(entry.getKey()) || !encodeNode(buf, child, entry.getValue())) {
                return false;
              }
            }
          }
          return buf.writeByte(0);
        }
        return false;
      case K_RECORD:
        return encodeRecord(buf, spec, v);
      default:
        return false;
    }
  }

  static boolean writeDirect(NodeSpec spec, @Nullable Object datum, BinaryEncoder out)
      throws IOException {
    FastAvroBuffer buf = TL_BUF.get();
    buf.reset();
    if (encodeNode(buf, spec, datum)) {
      out.writeFixed(buf.bytes, 0, buf.pos);
      return true;
    }
    return false;
  }

  @Override
  public void write(T datum, Encoder out) throws IOException {
    NodeSpec spec = compiledSpec;
    if (spec != null
        && out instanceof BinaryEncoder
        && writeDirect(spec, datum, (BinaryEncoder) out)) {
      return;
    }
    super.write(datum, out);
  }
}
