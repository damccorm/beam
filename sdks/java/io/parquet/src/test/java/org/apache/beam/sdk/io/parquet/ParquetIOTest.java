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

import static java.util.stream.Collectors.toList;
import static org.apache.beam.sdk.transforms.display.DisplayDataMatchers.hasDisplayItem;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.Serializable;
import java.io.UnsupportedEncodingException;
import java.util.ArrayList;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.io.JsonEncoder;
import org.apache.avro.reflect.ReflectData;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;
import org.apache.beam.sdk.extensions.avro.schemas.utils.AvroUtils;
import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.io.parquet.ParquetIO.GenericRecordPassthroughFn;
import org.apache.beam.sdk.io.range.OffsetRange;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetInputFormat;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.api.Binary;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Test on the {@link ParquetIO}. */
@RunWith(JUnit4.class)
public class ParquetIOTest implements Serializable {
  @Rule public transient TestPipeline mainPipeline = TestPipeline.create();

  @Rule public transient TestPipeline readPipeline = TestPipeline.create();

  @Rule public transient TemporaryFolder temporaryFolder = new TemporaryFolder();

  private static final String SCHEMA_STRING =
      "{"
          + "\"type\":\"record\", "
          + "\"name\":\"testrecord\","
          + "\"fields\":["
          + "    {\"name\":\"name\",\"type\":\"string\"},"
          + "    {\"name\":\"id\",\"type\":\"string\"}"
          + "  ]"
          + "}";

  private static final Schema SCHEMA = new Schema.Parser().parse(SCHEMA_STRING);

  private static final String REQUESTED_SCHEMA_STRING =
      "{"
          + "\"type\":\"record\", "
          + "\"name\":\"testrecord\","
          + "\"fields\":["
          + "    {\"name\":\"id\",\"type\":\"string\"}"
          + "  ]"
          + "}";

  private static final String REQUESTED_SCHEMA_ENCODER_STRING =
      "{"
          + "\"type\":\"record\", "
          + "\"name\":\"testrecord\","
          + "\"fields\":["
          + "    {\"name\":\"name\",\"type\":[\"string\",\"null\"]},"
          + "    {\"name\":\"id\",\"type\":\"string\"}"
          + "  ]"
          + "}";

  private static final Schema REQUESTED_ENCODER_SCHEMA =
      new Schema.Parser().parse(REQUESTED_SCHEMA_ENCODER_STRING);
  private static final Schema REQUESTED_SCHEMA = new Schema.Parser().parse(REQUESTED_SCHEMA_STRING);
  private static final String[] SCIENTISTS =
      new String[] {
        "Einstein", "Darwin", "Copernicus", "Pasteur", "Curie",
        "Faraday", "Newton", "Bohr", "Galilei", "Maxwell"
      };

  @Test
  public void testWriteAndReadWithProjection() {
    List<GenericRecord> requestRecords = generateRequestedRecords(1000);
    List<GenericRecord> records = generateGenericRecords(1000);

    mainPipeline
        .apply(Create.of(records).withCoder(AvroCoder.of(SCHEMA)))
        .apply(
            FileIO.<GenericRecord>write()
                .via(ParquetIO.sink(SCHEMA))
                .to(temporaryFolder.getRoot().getAbsolutePath()));
    mainPipeline.run().waitUntilFinish();

    PCollection<GenericRecord> readBack =
        readPipeline.apply(
            ParquetIO.read(SCHEMA)
                .from(temporaryFolder.getRoot().getAbsolutePath() + "/*")
                .withProjection(REQUESTED_SCHEMA, REQUESTED_ENCODER_SCHEMA));
    PAssert.that(readBack).containsInAnyOrder(requestRecords);
    readPipeline.run().waitUntilFinish();
  }

  @Test
  public void testBlockTracker() {
    OffsetRange range = new OffsetRange(0, 1);
    ParquetIO.ReadFiles.BlockTracker tracker = new ParquetIO.ReadFiles.BlockTracker(range, 7, 3);
    assertEquals(tracker.getProgress().getWorkRemaining(), 1.0, 0.01);
    assertEquals(tracker.getProgress().getWorkCompleted(), 0.0, 0.01);
    tracker.tryClaim(0L);
    tracker.tryClaim(1L);
    assertEquals(tracker.getProgress().getWorkRemaining(), 0.0, 0.01);
    assertEquals(tracker.getProgress().getWorkCompleted(), 1.0, 0.01);
  }

  @Test
  public void testSplitBlockWithLimit() {
    ParquetIO.ReadFiles.SplitReadFn<GenericRecord> testFn =
        new ParquetIO.ReadFiles.SplitReadFn<>(
            null, null, ParquetIO.GenericRecordPassthroughFn.create(), null);
    ArrayList<BlockMetaData> blockList = new ArrayList<>();
    ArrayList<OffsetRange> rangeList;
    BlockMetaData testBlock = mock(BlockMetaData.class);
    when(testBlock.getTotalByteSize()).thenReturn((long) 60);
    rangeList = testFn.splitBlockWithLimit(0, blockList.size(), blockList, 200);
    assertTrue(rangeList.isEmpty());
    for (int i = 0; i < 6; i++) {
      blockList.add(testBlock);
    }
    rangeList = testFn.splitBlockWithLimit(1, blockList.size(), blockList, 200);
    assertEquals(1L, rangeList.get(0).getFrom());
    assertEquals(5L, rangeList.get(0).getTo());
    assertEquals(5L, rangeList.get(1).getFrom());
    assertEquals(6L, rangeList.get(1).getTo());
    assertEquals(2L, rangeList.size());
  }

  @Test
  public void testWriteAndRead() {
    List<GenericRecord> records = generateGenericRecords(1000);

    mainPipeline
        .apply(Create.of(records).withCoder(AvroCoder.of(SCHEMA)))
        .apply(
            FileIO.<GenericRecord>write()
                .via(ParquetIO.sink(SCHEMA))
                .to(temporaryFolder.getRoot().getAbsolutePath()));
    mainPipeline.run().waitUntilFinish();

    ParquetIO.Read read = ParquetIO.read(SCHEMA);

    PCollection<GenericRecord> readBack =
        readPipeline.apply(read.from(temporaryFolder.getRoot().getAbsolutePath() + "/*"));
    PAssert.that(readBack).containsInAnyOrder(records);
    readPipeline.run().waitUntilFinish();
  }

  @Test
  public void testWriteAndReadZstd() {
    List<GenericRecord> records = generateGenericRecords(2000);

    mainPipeline
        .apply(Create.of(records).withCoder(AvroCoder.of(SCHEMA)))
        .apply(
            FileIO.<GenericRecord>write()
                .via(
                    ParquetIO.sink(SCHEMA)
                        .withCompressionCodec(
                            org.apache.parquet.hadoop.metadata.CompressionCodecName.ZSTD)
                        .withPageSize(4096)
                        .withRowGroupSize(65536))
                .to(temporaryFolder.getRoot().getAbsolutePath()));
    mainPipeline.run().waitUntilFinish();

    PCollection<GenericRecord> readBack =
        readPipeline.apply(
            ParquetIO.read(SCHEMA).from(temporaryFolder.getRoot().getAbsolutePath() + "/*"));
    PAssert.that(readBack).containsInAnyOrder(records);
    readPipeline.run().waitUntilFinish();
  }

  @Test
  public void testShouldBufferWholeFileWithDefaultOptions() {
    Configuration defaultConf = new Configuration();
    org.apache.parquet.ParquetReadOptions defaultOpts =
        org.apache.parquet.HadoopReadOptions.builder(defaultConf).build();
    // ParquetReadOptions.useRecordFilter() defaults to true even when no predicate is configured;
    // whole-file buffering must still activate when recordFilter is NOOP.
    org.junit.Assert.assertTrue(defaultOpts.useRecordFilter());
    org.junit.Assert.assertTrue(
        ParquetIO.ReadFiles.SplitReadFn.shouldBufferWholeFile(
            null, defaultOpts, true, 28L * 1024 * 1024));
    // Rejected when projected, partial restriction, empty, or over 32 MiB.
    org.junit.Assert.assertFalse(
        ParquetIO.ReadFiles.SplitReadFn.shouldBufferWholeFile(
            SCHEMA_STRING, defaultOpts, true, 28L * 1024 * 1024));
    org.junit.Assert.assertFalse(
        ParquetIO.ReadFiles.SplitReadFn.shouldBufferWholeFile(
            null, defaultOpts, false, 28L * 1024 * 1024));
    org.junit.Assert.assertFalse(
        ParquetIO.ReadFiles.SplitReadFn.shouldBufferWholeFile(null, defaultOpts, true, 0L));
    org.junit.Assert.assertFalse(
        ParquetIO.ReadFiles.SplitReadFn.shouldBufferWholeFile(
            null, defaultOpts, true, 33L * 1024 * 1024));
    // Rejected when a real filter predicate is configured.
    Configuration filteredConf = new Configuration();
    org.apache.parquet.hadoop.ParquetInputFormat.setFilterPredicate(
        filteredConf,
        org.apache.parquet.filter2.predicate.FilterApi.eq(
            org.apache.parquet.filter2.predicate.FilterApi.intColumn("id"), 1));
    org.apache.parquet.ParquetReadOptions filteredOpts =
        org.apache.parquet.HadoopReadOptions.builder(filteredConf).build();
    org.junit.Assert.assertFalse(
        ParquetIO.ReadFiles.SplitReadFn.shouldBufferWholeFile(
            null, filteredOpts, true, 28L * 1024 * 1024));
  }

  @Test
  public void testBeamParquetInputFileWithOversizedPooledBuffer() throws Exception {
    // 16-byte synthetic file: 4-byte magic + 4-byte footer payload + 4-byte LE len(4) + "PAR1".
    byte[] fileBytes =
        new byte[] {'P', 'A', 'R', '1', 10, 20, 30, 40, 4, 0, 0, 0, 'P', 'A', 'R', '1'};
    byte[] oversized = new byte[64];
    System.arraycopy(fileBytes, 0, oversized, 0, fileBytes.length);
    java.util.Arrays.fill(oversized, fileBytes.length, oversized.length, (byte) 0x7F);
    java.io.File tmp = temporaryFolder.newFile("oversized.parquet");
    java.nio.file.Files.write(tmp.toPath(), fileBytes);
    try (java.nio.channels.SeekableByteChannel ch =
        java.nio.file.Files.newByteChannel(tmp.toPath())) {
      ch.position(fileBytes.length); // simulates channel at EOF after whole-file read
      ParquetIO.ReadFiles.BeamParquetInputFile inputFile =
          new ParquetIO.ReadFiles.BeamParquetInputFile(ch, oversized, 0L, fileBytes.length);
      org.junit.Assert.assertEquals(fileBytes.length, inputFile.getLength());
      try (org.apache.parquet.io.SeekableInputStream stream = inputFile.newStream()) {
        org.junit.Assert.assertEquals(0L, stream.getPos());
        byte[] readBack = new byte[fileBytes.length];
        stream.readFully(readBack);
        org.junit.Assert.assertArrayEquals(fileBytes, readBack);
        byte[] tail = inputFile.extractFooterTail();
        org.junit.Assert.assertNotNull(tail);
        org.junit.Assert.assertArrayEquals(
            java.util.Arrays.copyOfRange(fileBytes, 4, 16), tail);
      }
    }
  }

  private static org.apache.parquet.hadoop.metadata.ColumnChunkMetaData makeChunk(
      String name, long start, long size) {
    org.apache.parquet.schema.PrimitiveType type =
        org.apache.parquet.schema.Types.optional(
                org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
            .named(name);
    return org.apache.parquet.hadoop.metadata.ColumnChunkMetaData.get(
        org.apache.parquet.hadoop.metadata.ColumnPath.fromDotString(name),
        type,
        org.apache.parquet.hadoop.metadata.CompressionCodecName.SNAPPY,
        null,
        java.util.Collections.singleton(org.apache.parquet.column.Encoding.PLAIN),
        org.apache.parquet.column.statistics.Statistics.createStats(type),
        start,
        0L,
        100L,
        size,
        size);
  }

  @Test
  public void testComputeDenseRowGroupSpan() {
    long mib = 1024L * 1024;
    // Dense projection (like B6B): [4, 3M) + 1M gap + [4M, 20M) = 19M/20M (95%), trailing 8M skipped.
    org.apache.parquet.hadoop.metadata.BlockMetaData dense =
        new org.apache.parquet.hadoop.metadata.BlockMetaData();
    dense.addColumn(makeChunk("a", 4L, 3 * mib));
    dense.addColumn(makeChunk("skip_mid", 4L + 3 * mib, 1 * mib));
    dense.addColumn(makeChunk("b", 4L + 4 * mib, 16 * mib));
    dense.addColumn(makeChunk("skip_tail", 4L + 20 * mib, 8 * mib));
    java.util.Set<org.apache.parquet.hadoop.metadata.ColumnPath> req =
        new java.util.HashSet<>(
            java.util.Arrays.asList(
                org.apache.parquet.hadoop.metadata.ColumnPath.fromDotString("a"),
                org.apache.parquet.hadoop.metadata.ColumnPath.fromDotString("b")));
    long[] span = ParquetIO.ReadFiles.SplitReadFn.computeDenseRowGroupSpan(dense, req);
    org.junit.Assert.assertNotNull(span);
    org.junit.Assert.assertEquals(4L, span[0]);
    org.junit.Assert.assertEquals(20 * mib, span[1]);

    // Sparse projection (2M + 2M across 20M span = 20% < 75%) is rejected.
    org.apache.parquet.hadoop.metadata.BlockMetaData sparse =
        new org.apache.parquet.hadoop.metadata.BlockMetaData();
    sparse.addColumn(makeChunk("a", 0L, 2 * mib));
    sparse.addColumn(makeChunk("skip", 2 * mib, 16 * mib));
    sparse.addColumn(makeChunk("b", 18 * mib, 2 * mib));
    org.junit.Assert.assertNull(
        ParquetIO.ReadFiles.SplitReadFn.computeDenseRowGroupSpan(sparse, req));

    // Too small (< 16 MiB) is rejected.
    org.apache.parquet.hadoop.metadata.BlockMetaData small =
        new org.apache.parquet.hadoop.metadata.BlockMetaData();
    small.addColumn(makeChunk("a", 0L, 10 * mib));
    org.junit.Assert.assertNull(
        ParquetIO.ReadFiles.SplitReadFn.computeDenseRowGroupSpan(small, req));

    // Too large (> 32 MiB) is rejected.
    org.apache.parquet.hadoop.metadata.BlockMetaData large =
        new org.apache.parquet.hadoop.metadata.BlockMetaData();
    large.addColumn(makeChunk("a", 0L, 33 * mib));
    org.junit.Assert.assertNull(
        ParquetIO.ReadFiles.SplitReadFn.computeDenseRowGroupSpan(large, req));
  }

  @Test
  public void testBeamParquetInputFilePrefetchRangeAndClear() throws Exception {
    byte[] fileBytes = new byte[128];
    for (int i = 0; i < fileBytes.length; i++) {
      fileBytes[i] = (byte) (i ^ 0x5A);
    }
    java.io.File tmp = temporaryFolder.newFile("prefetch.parquet");
    java.nio.file.Files.write(tmp.toPath(), fileBytes);
    try (java.nio.channels.SeekableByteChannel ch =
        java.nio.file.Files.newByteChannel(tmp.toPath())) {
      ParquetIO.ReadFiles.BeamParquetInputFile inputFile =
          new ParquetIO.ReadFiles.BeamParquetInputFile(ch);
      try (org.apache.parquet.io.SeekableInputStream stream = inputFile.newStream()) {
        // Simulate footer read leaving channel near EOF.
        stream.seek(120);
        byte[] tail = new byte[8];
        stream.readFully(tail);
        // Prefetch middle range [10, 70) into oversized pooled buffer.
        byte[] buf = new byte[100];
        org.junit.Assert.assertTrue(inputFile.prefetchRange(10, 60, buf));
        stream.seek(20);
        byte[] mid = new byte[30];
        stream.readFully(mid);
        org.junit.Assert.assertArrayEquals(java.util.Arrays.copyOfRange(fileBytes, 20, 50), mid);
        // Read outside prefetched range still works via underlying channel.
        stream.seek(90);
        byte[] after = new byte[10];
        stream.readFully(after);
        org.junit.Assert.assertArrayEquals(java.util.Arrays.copyOfRange(fileBytes, 90, 100), after);
        // Clearing detaches the pooled buffer without breaking subsequent reads.
        inputFile.clearPrefetchRange(buf);
        java.util.Arrays.fill(buf, (byte) 0);
        stream.seek(20);
        byte[] mid2 = new byte[30];
        stream.readFully(mid2);
        org.junit.Assert.assertArrayEquals(java.util.Arrays.copyOfRange(fileBytes, 20, 50), mid2);
      }
    }
  }

  @Test
  public void testPooledHeapByteBufferAllocator() {
    int[] probeSizes = {
      4096, 4097, 5120, 5121, 6144, 7168, 8192, 8193, 163840, 209715, 262144, 1048576, 4194304
    };
    for (int sz : probeSizes) {
      int b = ParquetIO.PooledHeapByteBufferAllocator.bucketFor(sz);
      int cap = ParquetIO.PooledHeapByteBufferAllocator.bucketSize(b);
      assertTrue("cap " + cap + " < sz " + sz, cap >= sz);
      if (b > 0) {
        int prev = ParquetIO.PooledHeapByteBufferAllocator.bucketSize(b - 1);
        assertTrue("prev " + prev + " >= sz " + sz, prev < sz);
      }
    }

    ParquetIO.PooledHeapByteBufferAllocator alloc =
        new ParquetIO.PooledHeapByteBufferAllocator(512 * 1024);
    assertEquals(false, alloc.isDirect());

    java.nio.ByteBuffer b1 = alloc.allocate(209715);
    assertEquals(209715, b1.capacity());
    assertEquals(209715, b1.limit());
    assertEquals(0, b1.position());
    assertEquals(0, b1.arrayOffset());
    byte[] backing = b1.array();
    assertEquals(229376, backing.length);
    alloc.release(b1);
    assertEquals(229376L, alloc.getPooledBytes());

    java.nio.ByteBuffer b2 = alloc.allocate(210000);
    assertEquals(0, b2.arrayOffset());
    assertTrue("expected pooled backing array reuse", b2.array() == backing);
    assertEquals(210000, b2.capacity());
    assertEquals(0L, alloc.getPooledBytes());
    alloc.release(b2);

    java.nio.ByteBuffer tiny = alloc.allocate(128);
    alloc.release(tiny);
    assertEquals(229376L, alloc.getPooledBytes());

    java.nio.ByteBuffer big1 = alloc.allocate(262144);
    java.nio.ByteBuffer big2 = alloc.allocate(262144);
    alloc.release(big1);
    alloc.release(big2);
    assertTrue(alloc.getPooledBytes() <= 512 * 1024);
  }

  @Test
  public void testWriteWithRowGroupSizeAndRead() {
    List<GenericRecord> records = generateGenericRecords(1000);

    mainPipeline
        .apply(Create.of(records).withCoder(AvroCoder.of(SCHEMA)))
        .apply(
            FileIO.<GenericRecord>write()
                .via(ParquetIO.sink(SCHEMA).withRowGroupSize(1500))
                .to(temporaryFolder.getRoot().getAbsolutePath()));
    mainPipeline.run().waitUntilFinish();
    PCollection<GenericRecord> readBack =
        readPipeline.apply(
            ParquetIO.read(SCHEMA).from(temporaryFolder.getRoot().getAbsolutePath() + "/*"));
    PAssert.that(readBack).containsInAnyOrder(records);
    readPipeline.run().waitUntilFinish();
  }

  @Test
  public void testWriteAndReadWithBeamSchema() {
    List<GenericRecord> records = generateGenericRecords(1000);

    mainPipeline
        .apply(Create.of(records).withCoder(AvroCoder.of(SCHEMA)))
        .apply(
            FileIO.<GenericRecord>write()
                .via(ParquetIO.sink(SCHEMA))
                .to(temporaryFolder.getRoot().getAbsolutePath()));

    mainPipeline.run().waitUntilFinish();

    PCollection<GenericRecord> readBackRecords =
        readPipeline.apply(
            ParquetIO.read(SCHEMA)
                .from(temporaryFolder.getRoot().getAbsolutePath() + "/*")
                .withBeamSchemas(true));

    PAssert.that(readBackRecords).containsInAnyOrder(records);
    readPipeline.run().waitUntilFinish();
  }

  @Test
  public void testWriteAndReadFilesAsJsonForUnknownSchema() {
    List<GenericRecord> records = generateGenericRecords(1000);

    mainPipeline
        .apply(Create.of(records).withCoder(AvroCoder.of(SCHEMA)))
        .apply(
            FileIO.<GenericRecord>write()
                .via(ParquetIO.sink(SCHEMA))
                .to(temporaryFolder.getRoot().getAbsolutePath()));
    mainPipeline.run().waitUntilFinish();

    PCollection<String> readBackAsJson =
        readPipeline.apply(
            ParquetIO.parseGenericRecords(ParseGenericRecordAsJsonFn.create())
                .from(temporaryFolder.getRoot().getAbsolutePath() + "/*"));

    PAssert.that(readBackAsJson).containsInAnyOrder(convertRecordsToJson(records));
    readPipeline.run().waitUntilFinish();
  }

  @Test
  public void testWriteAndReadFiles() {
    List<GenericRecord> records = generateGenericRecords(1000);

    ParquetIO.ReadFiles readFiles = ParquetIO.readFiles(SCHEMA);

    PCollection<GenericRecord> writeThenRead =
        mainPipeline
            .apply(Create.of(records).withCoder(AvroCoder.of(SCHEMA)))
            .apply(
                FileIO.<GenericRecord>write()
                    .via(ParquetIO.sink(SCHEMA))
                    .to(temporaryFolder.getRoot().getAbsolutePath()))
            .getPerDestinationOutputFilenames()
            .apply(Values.create())
            .apply(FileIO.matchAll())
            .apply(FileIO.readMatches())
            .apply(readFiles);

    PAssert.that(writeThenRead).containsInAnyOrder(records);

    mainPipeline.run().waitUntilFinish();
  }

  @Test
  public void testReadFilesAsJsonForUnknownSchemaFiles() {
    List<GenericRecord> records = generateGenericRecords(1000);
    List<String> expectedJsonRecords = convertRecordsToJson(records);

    ParquetIO.ParseFiles<String> parseFiles =
        ParquetIO.parseFilesGenericRecords(ParseGenericRecordAsJsonFn.create());

    PCollection<String> writeThenRead =
        mainPipeline
            .apply(Create.of(records).withCoder(AvroCoder.of(SCHEMA)))
            .apply(
                FileIO.<GenericRecord>write()
                    .via(ParquetIO.sink(SCHEMA))
                    .to(temporaryFolder.getRoot().getAbsolutePath()))
            .getPerDestinationOutputFilenames()
            .apply(Values.create())
            .apply(FileIO.matchAll())
            .apply(FileIO.readMatches())
            .apply(parseFiles);

    assertEquals(1000, expectedJsonRecords.size());
    PAssert.that(writeThenRead).containsInAnyOrder(expectedJsonRecords);

    mainPipeline.run().waitUntilFinish();
  }

  @Test
  public void testReadFilesAsRowForUnknownSchemaFiles() {
    List<GenericRecord> records = generateGenericRecords(1000);
    List<Row> expectedRows =
        records.stream().map(record -> AvroUtils.toBeamRowStrict(record, null)).collect(toList());

    PCollection<Row> writeThenRead =
        mainPipeline
            .apply(Create.of(records).withCoder(AvroCoder.of(SCHEMA)))
            .apply(
                FileIO.<GenericRecord>write()
                    .via(ParquetIO.sink(SCHEMA))
                    .to(temporaryFolder.getRoot().getAbsolutePath()))
            .getPerDestinationOutputFilenames()
            .apply(Values.create())
            .apply(FileIO.matchAll())
            .apply(FileIO.readMatches())
            .apply(
                ParquetIO.parseFilesGenericRecords(
                        (SerializableFunction<GenericRecord, Row>)
                            record -> AvroUtils.toBeamRowStrict(record, null))
                    .withCoder(SchemaCoder.of(AvroUtils.toBeamSchema(SCHEMA))));

    PAssert.that(writeThenRead).containsInAnyOrder(expectedRows);

    mainPipeline.run().waitUntilFinish();
  }

  @Test
  @SuppressWarnings({"nullable", "ConstantConditions"} /* forced check. */)
  public void testReadFilesUnknownSchemaFilesForGenericRecordThrowException() {
    IllegalArgumentException illegalArgumentException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ParquetIO.parseFilesGenericRecords(GenericRecordPassthroughFn.create())
                    .expand(null));

    assertEquals(
        "Parse can't be used for reading as GenericRecord.", illegalArgumentException.getMessage());
  }

  private List<GenericRecord> generateGenericRecords(long count) {
    List<GenericRecord> data = new ArrayList<>();
    GenericRecordBuilder builder = new GenericRecordBuilder(SCHEMA);
    for (int i = 0; i < count; i++) {
      int index = i % SCIENTISTS.length;
      GenericRecord record =
          builder.set("name", SCIENTISTS[index]).set("id", Integer.toString(i)).build();
      data.add(record);
    }
    return data;
  }

  private List<GenericRecord> generateRequestedRecords(long count) {
    ArrayList<GenericRecord> data = new ArrayList<>();
    GenericRecordBuilder builder = new GenericRecordBuilder(REQUESTED_ENCODER_SCHEMA);
    for (int i = 0; i < count; i++) {
      GenericRecord record = builder.set("id", Integer.toString(i)).set("name", null).build();
      data.add(record);
    }
    return data;
  }

  @Test
  public void testReadDisplayData() {
    Configuration configuration = new Configuration();
    configuration.set("parquet.foo", "foo");
    DisplayData displayData =
        DisplayData.from(
            ParquetIO.read(SCHEMA)
                .from("foo.parquet")
                .withProjection(REQUESTED_SCHEMA, SCHEMA)
                .withAvroDataModel(GenericData.get())
                .withConfiguration(configuration));

    assertThat(displayData, hasDisplayItem("filePattern", "foo.parquet"));
    assertThat(displayData, hasDisplayItem("schema", SCHEMA.toString()));
    assertThat(displayData, hasDisplayItem("inferBeamSchema", false));
    assertThat(displayData, hasDisplayItem("projectionSchema", REQUESTED_SCHEMA.toString()));
    assertThat(displayData, hasDisplayItem("avroDataModel", GenericData.get().toString()));
    assertThat(displayData, hasDisplayItem("parquet.foo", "foo"));
  }

  public static class TestRecord {
    String name;

    public TestRecord(String name) {
      this.name = name;
    }
  }

  @Test(expected = org.apache.beam.sdk.Pipeline.PipelineExecutionException.class)
  public void testWriteAndReadUsingReflectDataSchemaWithoutDataModelThrowsException() {
    Schema testRecordSchema = ReflectData.get().getSchema(TestRecord.class);

    List<GenericRecord> records = generateGenericRecords(1000);
    mainPipeline
        .apply(Create.of(records).withCoder(AvroCoder.of(testRecordSchema)))
        .apply(
            FileIO.<GenericRecord>write()
                .via(ParquetIO.sink(testRecordSchema))
                .to(temporaryFolder.getRoot().getAbsolutePath()));
    mainPipeline.run().waitUntilFinish();

    PCollection<GenericRecord> readBack =
        readPipeline.apply(
            ParquetIO.read(testRecordSchema)
                .from(temporaryFolder.getRoot().getAbsolutePath() + "/*"));

    PAssert.that(readBack).containsInAnyOrder(records);
    readPipeline.run().waitUntilFinish();
  }

  @Test
  public void testWriteAndReadUsingReflectDataSchemaWithDataModel() {
    Schema testRecordSchema = ReflectData.get().getSchema(TestRecord.class);

    List<GenericRecord> records = generateGenericRecords(1000);
    mainPipeline
        .apply(Create.of(records).withCoder(AvroCoder.of(testRecordSchema)))
        .apply(
            FileIO.<GenericRecord>write()
                .via(ParquetIO.sink(testRecordSchema))
                .to(temporaryFolder.getRoot().getAbsolutePath()));
    mainPipeline.run().waitUntilFinish();

    PCollection<GenericRecord> readBack =
        readPipeline.apply(
            ParquetIO.read(testRecordSchema)
                .withAvroDataModel(GenericData.get())
                .from(temporaryFolder.getRoot().getAbsolutePath() + "/*"));

    PAssert.that(readBack).containsInAnyOrder(records);
    readPipeline.run().waitUntilFinish();
  }

  @Test
  public void testWriteAndReadUsingGenericDataSchemaWithDataModel() {
    Schema schema = new Schema.Parser().parse(SCHEMA_STRING);

    List<GenericRecord> records = generateGenericRecords(1000);
    mainPipeline
        .apply(Create.of(records).withCoder(AvroCoder.of(schema)))
        .apply(
            FileIO.<GenericRecord>write()
                .via(ParquetIO.sink(schema).withAvroDataModel(GenericData.get()))
                .to(temporaryFolder.getRoot().getAbsolutePath()));
    mainPipeline.run().waitUntilFinish();

    PCollection<GenericRecord> readBack =
        readPipeline.apply(
            ParquetIO.read(schema)
                .withAvroDataModel(GenericData.get())
                .from(temporaryFolder.getRoot().getAbsolutePath() + "/*"));

    PAssert.that(readBack).containsInAnyOrder(records);
    readPipeline.run().waitUntilFinish();
  }

  @Test
  public void testWriteAndReadWithConfiguration() {
    List<GenericRecord> records = generateGenericRecords(10);
    List<GenericRecord> expectedRecords = generateGenericRecords(1);

    mainPipeline
        .apply(Create.of(records).withCoder(AvroCoder.of(SCHEMA)))
        .apply(
            FileIO.<GenericRecord>write()
                .via(ParquetIO.sink(SCHEMA))
                .to(temporaryFolder.getRoot().getAbsolutePath()));
    mainPipeline.run().waitUntilFinish();

    Configuration configuration = new Configuration();
    FilterPredicate filterPredicate =
        FilterApi.eq(FilterApi.binaryColumn("id"), Binary.fromString("0"));
    ParquetInputFormat.setFilterPredicate(configuration, filterPredicate);
    PCollection<GenericRecord> readBack =
        readPipeline.apply(
            ParquetIO.read(SCHEMA)
                .from(temporaryFolder.getRoot().getAbsolutePath() + "/*")
                .withConfiguration(configuration));
    PAssert.that(readBack).containsInAnyOrder(expectedRecords);
    readPipeline.run().waitUntilFinish();
  }

  @Test
  public void testWriteAndReadFilesAsJsonForUnknownSchemaWithConfiguration() {
    List<GenericRecord> records = generateGenericRecords(10);
    List<GenericRecord> expectedRecords = generateGenericRecords(1);

    mainPipeline
        .apply(Create.of(records).withCoder(AvroCoder.of(SCHEMA)))
        .apply(
            FileIO.<GenericRecord>write()
                .via(ParquetIO.sink(SCHEMA))
                .to(temporaryFolder.getRoot().getAbsolutePath()));
    mainPipeline.run().waitUntilFinish();

    Configuration configuration = new Configuration();
    FilterPredicate filterPredicate =
        FilterApi.eq(FilterApi.binaryColumn("id"), Binary.fromString("0"));
    ParquetInputFormat.setFilterPredicate(configuration, filterPredicate);

    PCollection<String> readBackAsJson =
        readPipeline.apply(
            ParquetIO.parseGenericRecords(ParseGenericRecordAsJsonFn.create())
                .withConfiguration(configuration)
                .from(temporaryFolder.getRoot().getAbsolutePath() + "/*"));

    PAssert.that(readBackAsJson).containsInAnyOrder(convertRecordsToJson(expectedRecords));
    readPipeline.run().waitUntilFinish();
  }

  @Test
  public void testWriteWithDefaultWriterProperties() throws Exception {
    List<GenericRecord> records = generateGenericRecords(1000);

    mainPipeline
        .apply(Create.of(records).withCoder(AvroCoder.of(SCHEMA)))
        .apply(
            FileIO.<GenericRecord>write()
                .via(ParquetIO.sink(SCHEMA))
                .to(temporaryFolder.getRoot().getAbsolutePath()));
    mainPipeline.run().waitUntilFinish();

    File[] outputFiles = temporaryFolder.getRoot().listFiles((dir, name) -> !name.startsWith("."));
    assertTrue("Expected at least one output file", outputFiles != null && outputFiles.length > 0);

    org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(outputFiles[0].toURI());
    try (ParquetFileReader reader =
        ParquetFileReader.open(HadoopInputFile.fromPath(hadoopPath, new Configuration()))) {
      ParquetMetadata footer = reader.getFooter();

      // Verify bloom filters are absent by default.
      boolean hasBloomFilter =
          footer.getBlocks().stream()
              .flatMap(block -> block.getColumns().stream())
              .anyMatch(col -> col.getBloomFilterOffset() >= 0);
      assertFalse("Expected no bloom filters by default", hasBloomFilter);

      // Verify dictionary encoding is enabled by default.
      boolean hasDictionary =
          footer.getBlocks().stream()
              .flatMap(block -> block.getColumns().stream())
              .anyMatch(col -> col.getDictionaryPageOffset() > 0);
      assertTrue("Expected dictionary pages to be present by default", hasDictionary);
    }
  }

  @Test
  public void testWriteWithWriterProperties() throws Exception {
    List<GenericRecord> records = generateGenericRecords(1000);

    mainPipeline
        .apply(Create.of(records).withCoder(AvroCoder.of(SCHEMA)))
        .apply(
            FileIO.<GenericRecord>write()
                .via(
                    ParquetIO.sink(SCHEMA)
                        .withPageSize(256 * 1024)
                        .withDictionaryEncoding(false)
                        .withBloomFilterEnabled(true)
                        .withMinRowCountForPageSizeCheck(5))
                .to(temporaryFolder.getRoot().getAbsolutePath()));
    mainPipeline.run().waitUntilFinish();

    // Read back the file metadata and verify the settings took effect.
    File[] outputFiles = temporaryFolder.getRoot().listFiles((dir, name) -> !name.startsWith("."));
    assertTrue("Expected at least one output file", outputFiles != null && outputFiles.length > 0);

    org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(outputFiles[0].toURI());
    try (ParquetFileReader reader =
        ParquetFileReader.open(HadoopInputFile.fromPath(hadoopPath, new Configuration()))) {
      ParquetMetadata footer = reader.getFooter();

      // Verify bloom filters were written: at least one column should have a bloom filter.
      boolean hasBloomFilter =
          footer.getBlocks().stream()
              .flatMap(block -> block.getColumns().stream())
              .anyMatch(col -> col.getBloomFilterOffset() >= 0);
      assertTrue("Expected bloom filters to be present", hasBloomFilter);

      // Verify dictionary encoding was disabled: no columns should have dictionary pages.
      // getDictionaryPageOffset() returns 0 when no dictionary page is present.
      boolean hasDictionary =
          footer.getBlocks().stream()
              .flatMap(block -> block.getColumns().stream())
              .anyMatch(col -> col.getDictionaryPageOffset() > 0);
      assertFalse(
          "Expected no dictionary pages when dictionary encoding is disabled", hasDictionary);
    }

    // Verify the data still round-trips correctly.
    PCollection<GenericRecord> readBack =
        readPipeline.apply(
            ParquetIO.read(SCHEMA).from(temporaryFolder.getRoot().getAbsolutePath() + "/*"));
    PAssert.that(readBack).containsInAnyOrder(records);
    readPipeline.run().waitUntilFinish();
  }

  /** Returns list of JSON representation of GenericRecords. */
  private static List<String> convertRecordsToJson(List<GenericRecord> records) {
    return records.stream().map(ParseGenericRecordAsJsonFn.create()::apply).collect(toList());
  }

  /** Sample Parse function that converts GenericRecord as JSON. for testing. */
  private static class ParseGenericRecordAsJsonFn
      implements SerializableFunction<GenericRecord, String> {

    public static ParseGenericRecordAsJsonFn create() {
      return new ParseGenericRecordAsJsonFn();
    }

    @Override
    public String apply(GenericRecord input) {
      ByteArrayOutputStream baos = new ByteArrayOutputStream();

      try {
        JsonEncoder jsonEncoder = EncoderFactory.get().jsonEncoder(input.getSchema(), baos, true);
        new GenericDatumWriter<GenericRecord>(input.getSchema()).write(input, jsonEncoder);
        jsonEncoder.flush();
      } catch (IOException ioException) {
        throw new RuntimeException("error converting record to JSON", ioException);
      }
      try {
        return baos.toString("UTF-8");
      } catch (UnsupportedEncodingException e) {
        throw new RuntimeException(e);
      }
    }
  }
}
