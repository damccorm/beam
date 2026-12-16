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
import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.avro.AvroRuntimeException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.Decoder;
import org.apache.avro.specific.SpecificData;
import org.apache.avro.specific.SpecificRecord;
import org.apache.avro.util.Utf8;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Schema-compiled {@link GenericDatumReader} that reads directly from a {@link BinaryDecoder} when
 * writer and reader schemas are identical and no custom {@link GenericData} conversions are
 * registered, bypassing {@code ResolvingDecoder} symbol-stack dispatch and per-field schema
 * reflection.
 */
public class FastGenericDatumReader<T> extends GenericDatumReader<T> {

  private static final int MAX_DEPTH = 64;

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
  // Flattened nullable primitive opcodes to eliminate recursive decodeNode calls.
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
    final Schema schema;
    final boolean useJavaString;
    final @Nullable NodeSpec child;
    final @Nullable NodeSpec[] fields;
    final int fixedSize;
    final @Nullable Object[] enumValues;
    final @Nullable Constructor<? extends IndexedRecord> specificCtor;

    NodeSpec(
        int kind,
        Schema schema,
        boolean useJavaString,
        @Nullable NodeSpec child,
        @Nullable NodeSpec[] fields,
        int fixedSize,
        @Nullable Object[] enumValues,
        @Nullable Constructor<? extends IndexedRecord> specificCtor) {
      this.kind = kind;
      this.schema = schema;
      this.useJavaString = useJavaString;
      this.child = child;
      this.fields = fields;
      this.fixedSize = fixedSize;
      this.enumValues = enumValues;
      this.specificCtor = specificCtor;
    }
  }

  private transient @Nullable NodeSpec compiledSpec;

  public FastGenericDatumReader() {
    super();
  }

  public FastGenericDatumReader(Schema schema) {
    super(schema);
    recompile();
  }

  public FastGenericDatumReader(Schema writer, Schema reader) {
    super(writer, reader);
    recompile();
  }

  public FastGenericDatumReader(Schema writer, Schema reader, GenericData data) {
    super(writer, reader, data);
    recompile();
  }

  @Override
  public void setSchema(Schema writer) {
    super.setSchema(writer);
    recompile();
  }

  @Override
  public void setExpected(Schema reader) {
    super.setExpected(reader);
    recompile();
  }

  private void recompile() {
    Schema writer = getSchema();
    Schema reader = getExpected();
    GenericData data = getData();
    if (writer == null
        || reader == null
        || data.getClass() != GenericData.class
        || !data.getConversions().isEmpty()
        || !writer.equals(reader)) {
      this.compiledSpec = null;
      return;
    }
    this.compiledSpec = compileNode(reader, null, false, new HashSet<>(), 0);
  }

  static @Nullable NodeSpec compileForSpecific(
      @Nullable Schema writer,
      @Nullable Schema reader,
      SpecificData data,
      boolean defaultJavaString) {
    if (writer == null || reader == null) {
      return null;
    }
    if (!isWireCompatible(writer, reader, new HashSet<>(), 0)) {
      return null;
    }
    return compileNode(reader, data, defaultJavaString, new HashSet<>(), 0);
  }

  private static boolean isWireCompatible(
      Schema w, Schema r, Set<String> active, int depth) {
    if (depth > MAX_DEPTH) {
      return false;
    }
    if (w.equals(r)) {
      return true;
    }
    if (w.getType() != r.getType()) {
      return false;
    }
    switch (r.getType()) {
      case NULL:
      case BOOLEAN:
      case INT:
      case LONG:
      case FLOAT:
      case DOUBLE:
      case STRING:
      case BYTES:
        return true;
      case FIXED:
        return w.getFixedSize() == r.getFixedSize();
      case ENUM:
        return w.getEnumSymbols().equals(r.getEnumSymbols());
      case ARRAY:
        return isWireCompatible(w.getElementType(), r.getElementType(), active, depth + 1);
      case MAP:
        return isWireCompatible(w.getValueType(), r.getValueType(), active, depth + 1);
      case UNION:
        List<Schema> wb = w.getTypes();
        List<Schema> rb = r.getTypes();
        if (wb.size() != rb.size()) {
          return false;
        }
        for (int i = 0; i < wb.size(); i++) {
          if (!isWireCompatible(wb.get(i), rb.get(i), active, depth + 1)) {
            return false;
          }
        }
        return true;
      case RECORD:
        String key = w.getFullName() + "|" + r.getFullName();
        if (!active.add(key)) {
          return false;
        }
        try {
          List<Schema.Field> wf = w.getFields();
          List<Schema.Field> rf = r.getFields();
          if (wf.size() != rf.size()) {
            return false;
          }
          for (int i = 0; i < wf.size(); i++) {
            if (!wf.get(i).name().equals(rf.get(i).name())) {
              return false;
            }
            if (!isWireCompatible(wf.get(i).schema(), rf.get(i).schema(), active, depth + 1)) {
              return false;
            }
          }
          return true;
        } finally {
          active.remove(key);
        }
      default:
        return false;
    }
  }

  private static boolean isJavaString(Schema s, boolean defaultJavaString) {
    String prop = s.getProp(GenericData.STRING_PROP);
    if (prop != null) {
      return GenericData.StringType.String.toString().equals(prop);
    }
    return defaultJavaString;
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static @Nullable NodeSpec compileNode(
      Schema s,
      @Nullable SpecificData specificData,
      boolean defaultJavaString,
      Set<String> activeRecords,
      int depth) {
    if (depth > MAX_DEPTH) {
      return null;
    }
    if (specificData != null && s.getLogicalType() != null) {
      return null;
    }
    switch (s.getType()) {
      case NULL:
        return new NodeSpec(K_NULL, s, false, null, null, 0, null, null);
      case BOOLEAN:
        return new NodeSpec(K_BOOLEAN, s, false, null, null, 0, null, null);
      case INT:
        return new NodeSpec(K_INT, s, false, null, null, 0, null, null);
      case LONG:
        return new NodeSpec(K_LONG, s, false, null, null, 0, null, null);
      case FLOAT:
        return new NodeSpec(K_FLOAT, s, false, null, null, 0, null, null);
      case DOUBLE:
        return new NodeSpec(K_DOUBLE, s, false, null, null, 0, null, null);
      case STRING:
        if (s.getProp("java-class") != null) {
          return null;
        }
        return new NodeSpec(
            K_STRING, s, isJavaString(s, defaultJavaString), null, null, 0, null, null);
      case BYTES:
        if (s.getProp("java-class") != null) {
          return null;
        }
        return new NodeSpec(K_BYTES, s, false, null, null, 0, null, null);
      case FIXED:
        if (specificData != null) {
          return null;
        }
        return new NodeSpec(K_FIXED, s, false, null, null, s.getFixedSize(), null, null);
      case ENUM:
        {
          List<String> syms = s.getEnumSymbols();
          Object[] vals = new Object[syms.size()];
          if (specificData != null) {
            Class<?> enumCls = specificData.getClass(s);
            if (enumCls == null || !enumCls.isEnum()) {
              return null;
            }
            try {
              for (int i = 0; i < syms.size(); i++) {
                vals[i] = Enum.valueOf((Class<Enum>) enumCls, syms.get(i));
              }
            } catch (IllegalArgumentException e) {
              return null;
            }
          } else {
            for (int i = 0; i < syms.size(); i++) {
              vals[i] = new GenericData.EnumSymbol(s, syms.get(i));
            }
          }
          return new NodeSpec(K_ENUM, s, false, null, null, 0, vals, null);
        }
      case ARRAY:
        if (s.getProp("java-class") != null || s.getProp("java-element-class") != null) {
          return null;
        }
        NodeSpec elem =
            compileNode(
                s.getElementType(), specificData, defaultJavaString, activeRecords, depth + 1);
        return elem == null ? null : new NodeSpec(K_ARRAY, s, false, elem, null, 0, null, null);
      case MAP:
        if (s.getProp("java-key-class") != null || s.getProp("java-class") != null) {
          return null;
        }
        NodeSpec val =
            compileNode(
                s.getValueType(), specificData, defaultJavaString, activeRecords, depth + 1);
        return val == null
            ? null
            : new NodeSpec(
                K_MAP, s, isJavaString(s, defaultJavaString), val, null, 0, null, null);
      case UNION:
        List<Schema> branches = s.getTypes();
        if (branches.size() == 2) {
          Schema b0 = branches.get(0);
          Schema b1 = branches.get(1);
          if (b0.getType() == Schema.Type.NULL && b1.getType() != Schema.Type.NULL) {
            NodeSpec sub =
                compileNode(b1, specificData, defaultJavaString, activeRecords, depth + 1);
            if (sub == null) {
              return null;
            }
            int flatKind = flattenOptKind(sub.kind, true);
            if (flatKind != -1) {
              return new NodeSpec(flatKind, s, sub.useJavaString, null, null, 0, null, null);
            }
            return new NodeSpec(K_OPT_NULL_FIRST, s, false, sub, null, 0, null, null);
          } else if (b1.getType() == Schema.Type.NULL && b0.getType() != Schema.Type.NULL) {
            NodeSpec sub =
                compileNode(b0, specificData, defaultJavaString, activeRecords, depth + 1);
            if (sub == null) {
              return null;
            }
            int flatKind = flattenOptKind(sub.kind, false);
            if (flatKind != -1) {
              return new NodeSpec(flatKind, s, sub.useJavaString, null, null, 0, null, null);
            }
            return new NodeSpec(K_OPT_NULL_SECOND, s, false, sub, null, 0, null, null);
          }
        }
        return null;
      case RECORD:
        String fullName = s.getFullName();
        if (!activeRecords.add(fullName)) {
          return null;
        }
        try {
          Constructor<? extends IndexedRecord> specificCtor = null;
          if (specificData != null) {
            Class<?> cls = specificData.getClass(s);
            if (cls == null
                || !SpecificRecord.class.isAssignableFrom(cls)
                || !Modifier.isPublic(cls.getModifiers())
                || Modifier.isAbstract(cls.getModifiers())) {
              return null;
            }
            try {
              Constructor<? extends IndexedRecord> ctor =
                  ((Class<? extends IndexedRecord>) cls).getDeclaredConstructor();
              if (!Modifier.isPublic(ctor.getModifiers())) {
                return null;
              }
              specificCtor = ctor;
            } catch (NoSuchMethodException e) {
              return null;
            }
          }
          List<Schema.Field> schemaFields = s.getFields();
          NodeSpec[] compiledFields = new NodeSpec[schemaFields.size()];
          for (int i = 0; i < schemaFields.size(); i++) {
            NodeSpec fs =
                compileNode(
                    schemaFields.get(i).schema(),
                    specificData,
                    defaultJavaString,
                    activeRecords,
                    depth + 1);
            if (fs == null) {
              return null;
            }
            compiledFields[i] = fs;
          }
          return new NodeSpec(K_RECORD, s, false, null, compiledFields, 0, null, specificCtor);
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

  private static final int MAX_ARRAY_VM_LIMIT = Integer.MAX_VALUE - 8;
  private static final int MAX_STRING_LENGTH = readMaxStringLength();

  private static int readMaxStringLength() {
    String prop = System.getProperty("org.apache.avro.limits.string.maxLength");
    if (prop != null) {
      try {
        long parsed = Long.parseLong(prop.trim());
        if (parsed >= 0 && parsed <= MAX_ARRAY_VM_LIMIT) {
          return (int) parsed;
        }
      } catch (NumberFormatException ignored) {
        // Fall through to default limit.
      }
    }
    return MAX_ARRAY_VM_LIMIT;
  }

  /**
   * Reads an Avro string as a {@link Utf8}. When {@code old} is not reusable, allocates the exact
   * backing {@code byte[]} directly and wraps it via {@link Utf8#Utf8(byte[])}, avoiding {@link
   * BinaryDecoder#readString(Utf8)}'s {@code new Utf8()} + {@code setByteLength(len)} + {@code
   * Arrays.copyOf(EMPTY, len)} sequence. Compatible with Avro 1.8.2–1.11.x (no direct {@code
   * SystemLimitException} import).
   */
  private static Utf8 readUtf8(BinaryDecoder in, @Nullable Object old) throws IOException {
    if (old instanceof Utf8) {
      return in.readString((Utf8) old);
    }
    return readUtf8Fresh(in);
  }

  private static Utf8 readUtf8Fresh(BinaryDecoder in) throws IOException {
    long rawLen = in.readLong();
    if (rawLen < 0L) {
      throw new AvroRuntimeException("Malformed data. Length is negative: " + rawLen);
    }
    if (rawLen > MAX_STRING_LENGTH) {
      throw new AvroRuntimeException("String length " + rawLen + " exceeds maximum allowed");
    }
    int len = (int) rawLen;
    if (len == 0) {
      return new Utf8();
    }
    byte[] bytes = new byte[len];
    in.readFixed(bytes, 0, len);
    return new Utf8(bytes);
  }

  private static @Nullable Object decodeField(NodeSpec spec, @Nullable Object old, BinaryDecoder in)
      throws IOException {
    switch (spec.kind) {
      case K_STRING:
        return spec.useJavaString ? in.readString() : readUtf8(in, old);
      case K_LONG:
        return in.readLong();
      case K_INT:
        return in.readInt();
      case K_DOUBLE:
        return in.readDouble();
      case K_FLOAT:
        return in.readFloat();
      case K_BOOLEAN:
        return in.readBoolean();
      case K_BYTES:
        return in.readBytes(old instanceof ByteBuffer ? (ByteBuffer) old : null);
      case K_OPT1_STRING:
        {
          int idx = in.readIndex();
          if (idx == 0) {
            return null;
          }
          if (idx != 1) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return spec.useJavaString ? in.readString() : readUtf8(in, old);
        }
      case K_OPT1_LONG:
        {
          int idx = in.readIndex();
          if (idx == 0) {
            return null;
          }
          if (idx != 1) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return in.readLong();
        }
      case K_OPT1_INT:
        {
          int idx = in.readIndex();
          if (idx == 0) {
            return null;
          }
          if (idx != 1) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return in.readInt();
        }
      case K_OPT1_DOUBLE:
        {
          int idx = in.readIndex();
          if (idx == 0) {
            return null;
          }
          if (idx != 1) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return in.readDouble();
        }
      case K_OPT1_FLOAT:
        {
          int idx = in.readIndex();
          if (idx == 0) {
            return null;
          }
          if (idx != 1) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return in.readFloat();
        }
      case K_OPT1_BOOLEAN:
        {
          int idx = in.readIndex();
          if (idx == 0) {
            return null;
          }
          if (idx != 1) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return in.readBoolean();
        }
      case K_OPT1_BYTES:
        {
          int idx = in.readIndex();
          if (idx == 0) {
            return null;
          }
          if (idx != 1) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return in.readBytes(old instanceof ByteBuffer ? (ByteBuffer) old : null);
        }
      case K_OPT2_STRING:
        {
          int idx = in.readIndex();
          if (idx == 1) {
            return null;
          }
          if (idx != 0) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return spec.useJavaString ? in.readString() : readUtf8(in, old);
        }
      case K_OPT2_LONG:
        {
          int idx = in.readIndex();
          if (idx == 1) {
            return null;
          }
          if (idx != 0) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return in.readLong();
        }
      case K_OPT2_INT:
        {
          int idx = in.readIndex();
          if (idx == 1) {
            return null;
          }
          if (idx != 0) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return in.readInt();
        }
      case K_OPT2_DOUBLE:
        {
          int idx = in.readIndex();
          if (idx == 1) {
            return null;
          }
          if (idx != 0) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return in.readDouble();
        }
      case K_OPT2_FLOAT:
        {
          int idx = in.readIndex();
          if (idx == 1) {
            return null;
          }
          if (idx != 0) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return in.readFloat();
        }
      case K_OPT2_BOOLEAN:
        {
          int idx = in.readIndex();
          if (idx == 1) {
            return null;
          }
          if (idx != 0) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return in.readBoolean();
        }
      case K_OPT2_BYTES:
        {
          int idx = in.readIndex();
          if (idx == 1) {
            return null;
          }
          if (idx != 0) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return in.readBytes(old instanceof ByteBuffer ? (ByteBuffer) old : null);
        }
      default:
        return decodeComplexNode(spec, old, in);
    }
  }

  static @Nullable Object decodeNode(NodeSpec spec, @Nullable Object old, BinaryDecoder in)
      throws IOException {
    if (spec.kind == K_RECORD) {
      return decodeRecord(spec, old, in);
    }
    return decodeField(spec, old, in);
  }

  private static Object decodeRecord(NodeSpec spec, @Nullable Object old, BinaryDecoder in)
      throws IOException {
    NodeSpec[] fields = spec.fields;
    if (spec.specificCtor != null) {
      IndexedRecord rec;
      if (old != null && old.getClass() == spec.specificCtor.getDeclaringClass()) {
        rec = (IndexedRecord) old;
        for (int i = 0; i < fields.length; i++) {
          rec.put(i, decodeField(fields[i], rec.get(i), in));
        }
      } else {
        try {
          rec = spec.specificCtor.newInstance();
        } catch (ReflectiveOperationException e) {
          throw new IOException("Failed to instantiate SpecificRecord " + spec.schema, e);
        }
        for (int i = 0; i < fields.length; i++) {
          rec.put(i, decodeField(fields[i], null, in));
        }
      }
      return rec;
    }
    GenericData.Record rec;
    if (old instanceof GenericData.Record
        && ((GenericData.Record) old).getSchema().equals(spec.schema)) {
      rec = (GenericData.Record) old;
      for (int i = 0; i < fields.length; i++) {
        rec.put(i, decodeField(fields[i], rec.get(i), in));
      }
    } else {
      rec = new GenericData.Record(spec.schema);
      for (int i = 0; i < fields.length; i++) {
        rec.put(i, decodeField(fields[i], null, in));
      }
    }
    return rec;
  }

  private static @Nullable Object decodeComplexNode(
      NodeSpec spec, @Nullable Object old, BinaryDecoder in) throws IOException {
    switch (spec.kind) {
      case K_OPT_NULL_FIRST:
        {
          int idx = in.readIndex();
          if (idx == 0) {
            return null;
          }
          if (idx != 1) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return decodeNode(spec.child, old, in);
        }
      case K_OPT_NULL_SECOND:
        {
          int idx = in.readIndex();
          if (idx == 1) {
            return null;
          }
          if (idx != 0) {
            throw new IOException("Invalid union index " + idx + " for " + spec.schema);
          }
          return decodeNode(spec.child, old, in);
        }
      case K_NULL:
        in.readNull();
        return null;
      case K_FIXED:
        {
          GenericData.Fixed fixed =
              (old instanceof GenericData.Fixed
                      && ((GenericData.Fixed) old).bytes().length == spec.fixedSize)
                  ? (GenericData.Fixed) old
                  : new GenericData.Fixed(spec.schema);
          in.readFixed(fixed.bytes(), 0, spec.fixedSize);
          return fixed;
        }
      case K_ENUM:
        {
          int ord = in.readEnum();
          return spec.enumValues[ord];
        }
      case K_ARRAY:
        {
          long l = in.readArrayStart();
          GenericData.Array<Object> array = new GenericData.Array<>((int) l, spec.schema);
          if (l > 0) {
            NodeSpec child = spec.child;
            int ck = child.kind;
            if (ck == K_STRING) {
              boolean useStr = child.useJavaString;
              do {
                for (long i = 0; i < l; i++) {
                  array.add(useStr ? in.readString() : readUtf8Fresh(in));
                }
              } while ((l = in.arrayNext()) > 0);
            } else if (ck == K_LONG) {
              do {
                for (long i = 0; i < l; i++) {
                  array.add(in.readLong());
                }
              } while ((l = in.arrayNext()) > 0);
            } else if (ck == K_DOUBLE) {
              do {
                for (long i = 0; i < l; i++) {
                  array.add(in.readDouble());
                }
              } while ((l = in.arrayNext()) > 0);
            } else if (ck == K_INT) {
              do {
                for (long i = 0; i < l; i++) {
                  array.add(in.readInt());
                }
              } while ((l = in.arrayNext()) > 0);
            } else {
              do {
                for (long i = 0; i < l; i++) {
                  array.add(decodeNode(child, null, in));
                }
              } while ((l = in.arrayNext()) > 0);
            }
          }
          return array;
        }
      case K_MAP:
        {
          long l = in.readMapStart();
          Map<Object, Object> map = new HashMap<>((int) Math.min(Math.max(l * 2L, 4L), 1024L));
          if (l > 0) {
            NodeSpec child = spec.child;
            boolean useStr = spec.useJavaString;
            do {
              for (long i = 0; i < l; i++) {
                Object key = useStr ? in.readString() : readUtf8Fresh(in);
                map.put(key, decodeNode(child, null, in));
              }
            } while ((l = in.mapNext()) > 0);
          }
          return map;
        }
      case K_RECORD:
        return decodeRecord(spec, old, in);
      default:
        throw new IOException("Unsupported compiled Avro node kind: " + spec.kind);
    }
  }

  @Override
  @SuppressWarnings("unchecked")
  public T read(T reuse, Decoder in) throws IOException {
    NodeSpec spec = compiledSpec;
    if (spec != null && in instanceof BinaryDecoder) {
      return (T) decodeNode(spec, reuse, (BinaryDecoder) in);
    }
    return super.read(reuse, in);
  }
}
