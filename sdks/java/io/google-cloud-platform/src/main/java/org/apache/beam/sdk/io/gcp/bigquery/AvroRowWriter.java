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

import java.io.IOException;
import java.util.Collections;
import org.apache.avro.Schema;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.io.DatumWriter;
import org.apache.beam.sdk.extensions.avro.io.AvroSink;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.util.MimeTypes;
import org.checkerframework.checker.nullness.qual.Nullable;

class AvroRowWriter<AvroT, T> extends BigQueryRowWriter<T> {
  private static final int AVRO_SYNC_INTERVAL = 256 * 1024;
  private final @Nullable DataFileWriter<AvroT> writer;
  private final AvroSink.@Nullable FastAvroOcfWriter<AvroT> fastWriter;
  private final Schema schema;
  private final SerializableFunction<AvroWriteRequest<T>, AvroT> toAvroRecord;

  AvroRowWriter(
      String basename,
      Schema schema,
      SerializableFunction<AvroWriteRequest<T>, AvroT> toAvroRecord,
      SerializableFunction<Schema, DatumWriter<AvroT>> writerFactory)
      throws Exception {
    super(basename, MimeTypes.BINARY);

    this.schema = schema;
    this.toAvroRecord = toAvroRecord;
    DatumWriter<AvroT> datumWriter = writerFactory.apply(schema);
    CodecFactory codec = AvroSink.fastSnappyCodecOrNull();
    // getOutputStream() is established by the superclass constructor, which the checker
    // cannot see through the partially-initialized receiver.
    @SuppressWarnings("nullness")
    AvroSink.FastAvroOcfWriter<AvroT> fast =
        AvroSink.tryCreateFastOcfWriter(
            datumWriter,
            codec,
            schema,
            Collections.emptyMap(),
            AVRO_SYNC_INTERVAL,
            getOutputStream());
    if (fast != null) {
      this.fastWriter = fast;
      this.writer = null;
      return;
    }
    this.fastWriter = null;
    @SuppressWarnings("nullness")
    DataFileWriter<AvroT> initializedWriter = new DataFileWriter<>(datumWriter).setCodec(codec);
    initializedWriter.setSyncInterval(AVRO_SYNC_INTERVAL);
    initializedWriter.setFlushOnEveryBlock(false);
    initializedWriter.create(schema, getOutputStream());
    this.writer = initializedWriter;
  }

  @Override
  public void write(T element) throws IOException, BigQueryRowSerializationException {
    AvroWriteRequest<T> writeRequest = new AvroWriteRequest<>(element, schema);
    AvroT serializedRequest;
    try {
      serializedRequest = toAvroRecord.apply(writeRequest);
    } catch (Exception e) {
      throw new BigQueryRowSerializationException(e);
    }
    if (fastWriter != null) {
      fastWriter.append(serializedRequest);
    } else if (writer != null) {
      writer.append(serializedRequest);
    }
  }

  public Schema getSchema() {
    return this.schema;
  }

  @Override
  public void close() throws IOException {
    if (fastWriter != null) {
      fastWriter.close();
    } else if (writer != null) {
      writer.close();
    }
    super.close();
  }
}
