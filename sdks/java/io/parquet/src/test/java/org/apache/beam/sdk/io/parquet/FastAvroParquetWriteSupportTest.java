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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.avro.AvroSchemaConverter;
import org.apache.parquet.avro.AvroWriteSupport;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.apache.parquet.schema.MessageType;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Round-trip parity tests for {@link FastAvroParquetWriteSupport} vs {@link AvroWriteSupport}. */
@RunWith(JUnit4.class)
public class FastAvroParquetWriteSupportTest {

  @Rule public TemporaryFolder tempFolder = new TemporaryFolder();

  private static final String SCHEMA_JSON =
      "{"
          + "\"type\":\"record\",\"name\":\"Root\",\"fields\":["
          + "{\"name\":\"id\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"seq_num\",\"type\":[\"null\",\"long\"],\"default\":null},"
          + "{\"name\":\"event_ts\",\"type\":[\"null\",{\"type\":\"long\",\"logicalType\":\"timestamp-micros\"}],\"default\":null},"
          + "{\"name\":\"metric_a\",\"type\":[\"null\",\"double\"],\"default\":null},"
          + "{\"name\":\"is_active\",\"type\":[\"null\",\"boolean\"],\"default\":null},"
          + "{\"name\":\"payload_bytes\",\"type\":[\"null\",\"bytes\"],\"default\":null},"
          + "{\"name\":\"tags\",\"type\":{\"type\":\"array\",\"items\":\"string\"}},"
          + "{\"name\":\"meta\",\"type\":[\"null\",{\"type\":\"record\",\"name\":\"Meta\",\"fields\":["
          + "  {\"name\":\"source\",\"type\":[\"null\",\"string\"]},"
          + "  {\"name\":\"score\",\"type\":[\"null\",\"long\"]}"
          + "]}]}"
          + "]}";

  @Test
  public void testParityWithAvroWriteSupportTwoAndThreeLevelLists() throws Exception {
    Schema schema = new Schema.Parser().parse(SCHEMA_JSON);
    Schema metaSchema = schema.getField("meta").schema().getTypes().get(1);

    GenericRecord r1 = new GenericData.Record(schema);
    r1.put("id", "rec-001");
    r1.put("seq_num", 12345L);
    r1.put("event_ts", 1796998400123456L);
    r1.put("metric_a", 3.14159);
    r1.put("is_active", true);
    r1.put("payload_bytes", ByteBuffer.wrap("hello-bytes".getBytes(StandardCharsets.UTF_8)));
    r1.put("tags", Arrays.asList("alpha", new Utf8("beta-\u65e5\u672c\u8a9e")));
    GenericRecord m1 = new GenericData.Record(metaSchema);
    m1.put("source", new Utf8("web"));
    m1.put("score", 42L);
    r1.put("meta", m1);

    GenericRecord r2 = new GenericData.Record(schema);
    r2.put("id", "rec-\u2603-unicode");
    r2.put("seq_num", null);
    r2.put("event_ts", null);
    r2.put("metric_a", -0.5);
    r2.put("is_active", false);
    r2.put("payload_bytes", null);
    r2.put("tags", Collections.emptyList());
    r2.put("meta", null);

    List<GenericRecord> inputs = Arrays.asList(r1, r2);

    for (boolean oldList : new boolean[] {true, false}) {
      Configuration conf = new Configuration();
      conf.setBoolean(AvroWriteSupport.WRITE_OLD_LIST_STRUCTURE, oldList);
      MessageType parquetSchema = new AvroSchemaConverter(conf).convert(schema);
      FastAvroParquetWriteSupport probe =
          new FastAvroParquetWriteSupport(parquetSchema, schema, null);
      probe.init(conf);
      assertTrue("Fast path should be enabled for oldList=" + oldList, probe.isFastPathEnabled());

      File refFile = new File(tempFolder.getRoot(), "ref_" + oldList + ".parquet");
      File fastFile = new File(tempFolder.getRoot(), "fast_" + oldList + ".parquet");

      try (ParquetWriter<GenericRecord> refWriter =
          AvroParquetWriter.<GenericRecord>builder(
                  HadoopOutputFile.fromPath(new org.apache.hadoop.fs.Path(refFile.toURI()), conf))
              .withSchema(schema)
              .withConf(conf)
              .build()) {
        for (GenericRecord r : inputs) {
          refWriter.write(r);
        }
      }

      try (ParquetWriter<GenericRecord> fastWriter =
          new FastAvroParquetWriteSupport.Builder(
                  HadoopOutputFile.fromPath(new org.apache.hadoop.fs.Path(fastFile.toURI()), conf),
                  schema)
              .withParquetSchema(parquetSchema)
              .withConf(conf)
              .build()) {
        for (GenericRecord r : inputs) {
          fastWriter.write(r);
        }
      }

      List<GenericRecord> refOut = readAll(refFile, conf);
      List<GenericRecord> fastOut = readAll(fastFile, conf);
      assertEquals("Parquet read parity mismatch for oldList=" + oldList, refOut, fastOut);
    }
  }

  private static List<GenericRecord> readAll(File file, Configuration conf) throws Exception {
    List<GenericRecord> out = new ArrayList<>();
    try (ParquetReader<GenericRecord> reader =
        AvroParquetReader.<GenericRecord>builder(
                HadoopInputFile.fromPath(new org.apache.hadoop.fs.Path(file.toURI()), conf))
            .withConf(conf)
            .build()) {
      GenericRecord rec;
      while ((rec = reader.read()) != null) {
        out.add(rec);
      }
    }
    return out;
  }
}
