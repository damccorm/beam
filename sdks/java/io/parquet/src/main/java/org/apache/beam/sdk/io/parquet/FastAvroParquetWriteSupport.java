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
package org.apache.beam.sdk.io.parquet;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.util.Utf8;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroSchemaConverter;
import org.apache.parquet.avro.AvroWriteSupport;
import org.apache.parquet.conf.ParquetConfiguration;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.api.WriteSupport;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.io.api.RecordConsumer;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Schema-compiled {@link AvroWriteSupport} for {@link GenericRecord} that writes fields directly to
 * Parquet's {@link RecordConsumer} via precompiled integer field indices and typed descriptors,
 * avoiding per-record {@code AvroSchemaConverter.getNonNull()}, {@code GenericData} lookup, and
 * generic {@code ListWriter} overhead.
 *
 * <p>Schemas containing unsupported constructs (custom Avro data models, active logical-type
 * conversions, maps, non-nullable unions, enums/fixed, or recursion) seamlessly fall back to {@link
 * AvroWriteSupport#write(Object)}.
 */
class FastAvroParquetWriteSupport extends AvroWriteSupport<GenericRecord> {

  private static final int MAX_DEPTH = 32;

  private static final int K_BOOLEAN = 1;
  private static final int K_INT = 2;
  private static final int K_LONG = 3;
  private static final int K_FLOAT = 4;
  private static final int K_DOUBLE = 5;
  private static final int K_STRING = 6;
  private static final int K_BYTES = 7;
  private static final int K_RECORD = 8;
  private static final int K_LIST_2LEVEL = 9;
  private static final int K_LIST_3LEVEL = 10;

  private static final class FieldSpec {
    final int avroPos;
    final int parquetIndex;
    final String parquetName;
    final ValueSpec valueSpec;

    FieldSpec(int avroPos, int parquetIndex, String parquetName, ValueSpec valueSpec) {
      this.avroPos = avroPos;
      this.parquetIndex = parquetIndex;
      this.parquetName = parquetName;
      this.valueSpec = valueSpec;
    }
  }

  private static final class ValueSpec {
    final int kind;
    final @Nullable FieldSpec[] fields;
    final @Nullable ValueSpec elemSpec;
    final @Nullable String repeatedName;
    final @Nullable String elementName;

    ValueSpec(
        int kind,
        @Nullable FieldSpec[] fields,
        @Nullable ValueSpec elemSpec,
        @Nullable String repeatedName,
        @Nullable String elementName) {
      this.kind = kind;
      this.fields = fields;
      this.elemSpec = elemSpec;
      this.repeatedName = repeatedName;
      this.elementName = elementName;
    }
  }

  private final Schema avroSchema;
  private final @Nullable GenericData customModel;
  private @Nullable ValueSpec compiledRoot;
  private @Nullable RecordConsumer consumer;
  private byte[] asciiScratch = new byte[512];

  FastAvroParquetWriteSupport(
      MessageType parquetSchema, Schema avroSchema, @Nullable GenericData model) {
    super(parquetSchema, avroSchema, model);
    this.avroSchema = avroSchema;
    this.customModel = model;
  }

  @Override
  public WriteContext init(Configuration configuration) {
    WriteContext ctx = super.init(configuration);
    if (configuration.get(AvroWriteSupport.AVRO_DATA_SUPPLIER) == null) {
      maybeCompile(ctx.getSchema());
    } else {
      this.compiledRoot = null;
    }
    return ctx;
  }

  @Override
  public WriteContext init(ParquetConfiguration configuration) {
    WriteContext ctx = super.init(configuration);
    if (configuration.get(AvroWriteSupport.AVRO_DATA_SUPPLIER) == null) {
      maybeCompile(ctx.getSchema());
    } else {
      this.compiledRoot = null;
    }
    return ctx;
  }

  boolean isFastPathEnabled() {
    return compiledRoot != null;
  }

  private void maybeCompile(MessageType parquetSchema) {
    if (customModel != null
        && (customModel.getClass() != GenericData.class
            || !customModel.getConversions().isEmpty())) {
      this.compiledRoot = null;
      return;
    }
    if (avroSchema.getType() != Schema.Type.RECORD) {
      this.compiledRoot = null;
      return;
    }
    this.compiledRoot = compileRecord(parquetSchema, avroSchema, new HashSet<>(), 0);
  }

  @Override
  public void prepareForWrite(RecordConsumer recordConsumer) {
    super.prepareForWrite(recordConsumer);
    this.consumer = recordConsumer;
  }

  private static @Nullable Schema unwrapNullable(Schema s) {
    if (s.getType() != Schema.Type.UNION) {
      return s;
    }
    List<Schema> branches = s.getTypes();
    if (branches.size() != 2) {
      return null;
    }
    Schema b0 = branches.get(0);
    Schema b1 = branches.get(1);
    if (b0.getType() == Schema.Type.NULL && b1.getType() != Schema.Type.NULL) {
      return b1;
    }
    if (b1.getType() == Schema.Type.NULL && b0.getType() != Schema.Type.NULL) {
      return b0;
    }
    return null;
  }

  private static boolean isSupportedLogicalType(@Nullable LogicalType lt, Schema.Type avroType) {
    if (lt == null) {
      return true;
    }
    if (avroType == Schema.Type.LONG
        && (lt.equals(LogicalTypes.timestampMicros())
            || lt.equals(LogicalTypes.timestampMillis())
            || lt.equals(LogicalTypes.timeMicros())
            || lt.equals(LogicalTypes.localTimestampMicros())
            || lt.equals(LogicalTypes.localTimestampMillis()))) {
      return true;
    }
    if (avroType == Schema.Type.INT
        && (lt.equals(LogicalTypes.date()) || lt.equals(LogicalTypes.timeMillis()))) {
      return true;
    }
    return false;
  }

  private static @Nullable ValueSpec compileRecord(
      GroupType parquetGroup, Schema avroRec, Set<String> active, int depth) {
    if (depth > MAX_DEPTH || avroRec.getType() != Schema.Type.RECORD) {
      return null;
    }
    String fullName = avroRec.getFullName();
    if (!active.add(fullName)) {
      return null;
    }
    try {
      List<Schema.Field> avroFields = avroRec.getFields();
      if (parquetGroup.getFieldCount() != avroFields.size()) {
        return null;
      }
      FieldSpec[] compiled = new FieldSpec[avroFields.size()];
      for (int i = 0; i < avroFields.size(); i++) {
        Schema.Field af = avroFields.get(i);
        Type pt = parquetGroup.getType(i);
        if (!pt.getName().equals(af.name())) {
          return null;
        }
        ValueSpec vs = compileValue(pt, af.schema(), active, depth + 1);
        if (vs == null) {
          return null;
        }
        compiled[i] = new FieldSpec(af.pos(), i, pt.getName(), vs);
      }
      return new ValueSpec(K_RECORD, compiled, null, null, null);
    } finally {
      active.remove(fullName);
    }
  }

  private static @Nullable ValueSpec compileValue(
      Type parquetType, Schema avroSchema, Set<String> active, int depth) {
    if (depth > MAX_DEPTH) {
      return null;
    }
    Schema nonNull = unwrapNullable(avroSchema);
    if (nonNull == null) {
      return null;
    }
    if (!isSupportedLogicalType(nonNull.getLogicalType(), nonNull.getType())) {
      return null;
    }
    switch (nonNull.getType()) {
      case BOOLEAN:
        return isPrim(parquetType, PrimitiveType.PrimitiveTypeName.BOOLEAN)
            ? new ValueSpec(K_BOOLEAN, null, null, null, null)
            : null;
      case INT:
        return isPrim(parquetType, PrimitiveType.PrimitiveTypeName.INT32)
            ? new ValueSpec(K_INT, null, null, null, null)
            : null;
      case LONG:
        return isPrim(parquetType, PrimitiveType.PrimitiveTypeName.INT64)
            ? new ValueSpec(K_LONG, null, null, null, null)
            : null;
      case FLOAT:
        return isPrim(parquetType, PrimitiveType.PrimitiveTypeName.FLOAT)
            ? new ValueSpec(K_FLOAT, null, null, null, null)
            : null;
      case DOUBLE:
        return isPrim(parquetType, PrimitiveType.PrimitiveTypeName.DOUBLE)
            ? new ValueSpec(K_DOUBLE, null, null, null, null)
            : null;
      case STRING:
        return isPrim(parquetType, PrimitiveType.PrimitiveTypeName.BINARY)
            ? new ValueSpec(K_STRING, null, null, null, null)
            : null;
      case BYTES:
        return isPrim(parquetType, PrimitiveType.PrimitiveTypeName.BINARY)
            ? new ValueSpec(K_BYTES, null, null, null, null)
            : null;
      case RECORD:
        if (parquetType.isPrimitive()) {
          return null;
        }
        return compileRecord(parquetType.asGroupType(), nonNull, active, depth + 1);
      case ARRAY:
        if (parquetType.isPrimitive()) {
          return null;
        }
        GroupType listGroup = parquetType.asGroupType();
        if (listGroup.getFieldCount() != 1) {
          return null;
        }
        Type repeated = listGroup.getType(0);
        if (!repeated.isRepetition(Type.Repetition.REPEATED)) {
          return null;
        }
        Schema elemAvro = nonNull.getElementType();
        // 3-level Parquet LIST: repeated group list { optional/required <elem> element; }
        if (!repeated.isPrimitive()
            && "list".equals(repeated.getName())
            && repeated.asGroupType().getFieldCount() == 1
            && "element".equals(repeated.asGroupType().getType(0).getName())) {
          Type elemParquet = repeated.asGroupType().getType(0);
          ValueSpec elemSpec = compileValue(elemParquet, elemAvro, active, depth + 1);
          if (elemSpec == null) {
            return null;
          }
          return new ValueSpec(K_LIST_3LEVEL, null, elemSpec, "list", "element");
        }
        // 2-level legacy Parquet LIST: repeated <elem> array; (requires non-nullable Avro element)
        if (elemAvro.getType() != Schema.Type.UNION) {
          ValueSpec elemSpec = compileValue(repeated, elemAvro, active, depth + 1);
          if (elemSpec == null) {
            return null;
          }
          return new ValueSpec(K_LIST_2LEVEL, null, elemSpec, repeated.getName(), null);
        }
        return null;
      default:
        return null;
    }
  }

  private static boolean isPrim(Type t, PrimitiveType.PrimitiveTypeName name) {
    return t.isPrimitive() && t.asPrimitiveType().getPrimitiveTypeName() == name;
  }

  private Binary toAvroStringBinary(Object v) {
    if (v instanceof Utf8) {
      Utf8 u = (Utf8) v;
      return Binary.fromReusedByteArray(u.getBytes(), 0, u.getByteLength());
    }
    if (v instanceof String) {
      String s = (String) v;
      int len = s.length();
      if (len <= 64) {
        if (asciiScratch.length < len) {
          asciiScratch = new byte[Math.max(len, asciiScratch.length << 1)];
        }
        byte[] buf = asciiScratch;
        boolean ascii = true;
        for (int i = 0; i < len; i++) {
          char c = s.charAt(i);
          if (c < 0x80) {
            buf[i] = (byte) c;
          } else {
            ascii = false;
            break;
          }
        }
        if (ascii) {
          return Binary.fromReusedByteArray(buf, 0, len);
        }
      }
      return Binary.fromConstantByteArray(s.getBytes(StandardCharsets.UTF_8));
    }
    if (v instanceof CharSequence) {
      return Binary.fromCharSequence((CharSequence) v);
    }
    return Binary.fromString(v.toString());
  }

  private void writeRecordFields(RecordConsumer rc, ValueSpec recSpec, IndexedRecord rec) {
    FieldSpec[] fields = recSpec.fields;
    for (int i = 0; i < fields.length; i++) {
      FieldSpec fs = fields[i];
      Object val = rec.get(fs.avroPos);
      if (val != null) {
        rc.startField(fs.parquetName, fs.parquetIndex);
        writeValue(rc, fs.valueSpec, val);
        rc.endField(fs.parquetName, fs.parquetIndex);
      }
    }
  }

  private void writeValue(RecordConsumer rc, ValueSpec spec, Object val) {
    switch (spec.kind) {
      case K_STRING:
        rc.addBinary(toAvroStringBinary(val));
        return;
      case K_LONG:
        rc.addLong(((Number) val).longValue());
        return;
      case K_DOUBLE:
        rc.addDouble(((Number) val).doubleValue());
        return;
      case K_INT:
        if (val instanceof Character) {
          rc.addInteger((Character) val);
        } else {
          rc.addInteger(((Number) val).intValue());
        }
        return;
      case K_FLOAT:
        rc.addFloat(((Number) val).floatValue());
        return;
      case K_BOOLEAN:
        rc.addBoolean((Boolean) val);
        return;
      case K_BYTES:
        if (val instanceof byte[]) {
          rc.addBinary(Binary.fromReusedByteArray((byte[]) val));
        } else {
          rc.addBinary(Binary.fromReusedByteBuffer((ByteBuffer) val));
        }
        return;
      case K_RECORD:
        rc.startGroup();
        writeRecordFields(rc, spec, (IndexedRecord) val);
        rc.endGroup();
        return;
      case K_LIST_2LEVEL:
        rc.startGroup();
        if (val instanceof List) {
          List<?> list = (List<?>) val;
          int n = list.size();
          if (n > 0) {
            rc.startField(spec.repeatedName, 0);
            ValueSpec elem = spec.elemSpec;
            for (int i = 0; i < n; i++) {
              writeValue(rc, elem, list.get(i));
            }
            rc.endField(spec.repeatedName, 0);
          }
        } else {
          Collection<?> col = (Collection<?>) val;
          if (!col.isEmpty()) {
            rc.startField(spec.repeatedName, 0);
            ValueSpec elem = spec.elemSpec;
            for (Object item : col) {
              writeValue(rc, elem, item);
            }
            rc.endField(spec.repeatedName, 0);
          }
        }
        rc.endGroup();
        return;
      case K_LIST_3LEVEL:
        rc.startGroup();
        if (val instanceof List) {
          List<?> list = (List<?>) val;
          int n = list.size();
          if (n > 0) {
            rc.startField(spec.repeatedName, 0);
            ValueSpec elem = spec.elemSpec;
            for (int i = 0; i < n; i++) {
              rc.startGroup();
              Object item = list.get(i);
              if (item != null) {
                rc.startField(spec.elementName, 0);
                writeValue(rc, elem, item);
                rc.endField(spec.elementName, 0);
              }
              rc.endGroup();
            }
            rc.endField(spec.repeatedName, 0);
          }
        } else {
          Collection<?> col = (Collection<?>) val;
          if (!col.isEmpty()) {
            rc.startField(spec.repeatedName, 0);
            ValueSpec elem = spec.elemSpec;
            for (Object item : col) {
              rc.startGroup();
              if (item != null) {
                rc.startField(spec.elementName, 0);
                writeValue(rc, elem, item);
                rc.endField(spec.elementName, 0);
              }
              rc.endGroup();
            }
            rc.endField(spec.repeatedName, 0);
          }
        }
        rc.endGroup();
        return;
      default:
        throw new IllegalStateException("Unsupported compiled Parquet value kind: " + spec.kind);
    }
  }

  @Override
  public void write(GenericRecord record) {
    ValueSpec root = compiledRoot;
    RecordConsumer rc = consumer;
    if (root != null && rc != null) {
      rc.startMessage();
      writeRecordFields(rc, root, record);
      rc.endMessage();
      return;
    }
    super.write(record);
  }

  /** {@link ParquetWriter.Builder} backed by {@link FastAvroParquetWriteSupport}. */
  static final class Builder extends ParquetWriter.Builder<GenericRecord, Builder> {
    private Schema schema;
    private @Nullable GenericData model;
    private @Nullable MessageType cachedParquetSchema;

    Builder(OutputFile file, Schema schema) {
      super(file);
      this.schema = schema;
    }

    Builder withDataModel(@Nullable GenericData model) {
      this.model = model;
      return this;
    }

    Builder withParquetSchema(@Nullable MessageType parquetSchema) {
      this.cachedParquetSchema = parquetSchema;
      return this;
    }

    @Override
    protected Builder self() {
      return this;
    }

    @Override
    protected WriteSupport<GenericRecord> getWriteSupport(Configuration conf) {
      MessageType parquetSchema =
          cachedParquetSchema != null
              ? cachedParquetSchema
              : new AvroSchemaConverter(conf).convert(schema);
      return new FastAvroParquetWriteSupport(parquetSchema, schema, model);
    }

    @Override
    protected WriteSupport<GenericRecord> getWriteSupport(ParquetConfiguration conf) {
      MessageType parquetSchema =
          cachedParquetSchema != null
              ? cachedParquetSchema
              : new AvroSchemaConverter(conf).convert(schema);
      return new FastAvroParquetWriteSupport(parquetSchema, schema, model);
    }
  }
}
