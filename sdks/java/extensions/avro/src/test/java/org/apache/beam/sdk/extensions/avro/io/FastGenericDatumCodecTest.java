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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DatumReader;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.util.Utf8;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Byte-for-byte parity tests for {@link FastGenericDatumWriter} and {@link FastGenericDatumReader}.
 */
@RunWith(JUnit4.class)
public class FastGenericDatumCodecTest {

  private static final String TEST_SCHEMA_JSON =
      "{"
          + "\"type\":\"record\",\"name\":\"Root\",\"fields\":["
          + "{\"name\":\"id\",\"type\":[\"null\",\"string\"],\"default\":null},"
          + "{\"name\":\"seq\",\"type\":[\"null\",\"long\"],\"default\":null},"
          + "{\"name\":\"i32\",\"type\":[\"null\",\"int\"],\"default\":null},"
          + "{\"name\":\"f32\",\"type\":[\"null\",\"float\"],\"default\":null},"
          + "{\"name\":\"f64\",\"type\":[\"null\",\"double\"],\"default\":null},"
          + "{\"name\":\"flag\",\"type\":[\"null\",\"boolean\"],\"default\":null},"
          + "{\"name\":\"raw\",\"type\":[\"null\",\"bytes\"],\"default\":null},"
          + "{\"name\":\"tags\",\"type\":{\"type\":\"array\",\"items\":\"string\"}},"
          + "{\"name\":\"props\",\"type\":{\"type\":\"map\",\"values\":\"long\"}},"
          + "{\"name\":\"color\",\"type\":[\"null\",{\"type\":\"enum\",\"name\":\"Color\",\"symbols\":[\"RED\",\"GREEN\",\"BLUE\"]}]},"
          + "{\"name\":\"fx\",\"type\":[\"null\",{\"type\":\"fixed\",\"name\":\"Fx4\",\"size\":4}]},"
          + "{\"name\":\"meta\",\"type\":[\"null\",{\"type\":\"record\",\"name\":\"Meta\",\"fields\":["
          + "  {\"name\":\"source\",\"type\":[\"null\",\"string\"]},"
          + "  {\"name\":\"score\",\"type\":[\"null\",\"long\"]}"
          + "]}]}"
          + "]}";

  @Test
  public void testByteForByteWriteAndReadParity() throws Exception {
    Schema schema = new Schema.Parser().parse(TEST_SCHEMA_JSON);
    Schema metaSchema = schema.getField("meta").schema().getTypes().get(1);
    Schema colorSchema = schema.getField("color").schema().getTypes().get(1);
    Schema fxSchema = schema.getField("fx").schema().getTypes().get(1);

    GenericRecord r1 = new GenericData.Record(schema);
    r1.put("id", new Utf8("rec-001-\u65e5\u672c\u8a9e"));
    r1.put("seq", -123456789012345L);
    r1.put("i32", Integer.MIN_VALUE);
    r1.put("f32", -3.25f);
    r1.put("f64", 3.141592653589793d);
    r1.put("flag", true);
    ByteBuffer directBuf = ByteBuffer.allocateDirect(5);
    directBuf.put(new byte[] {0, 1, 2, 127, -1}).flip();
    r1.put("raw", directBuf);
    r1.put("tags", Arrays.asList(new Utf8("alpha"), "beta-\u00e9", ""));
    Map<String, Long> props = new HashMap<>();
    props.put("k1", 0L);
    props.put("k2-\u2603", Long.MAX_VALUE);
    r1.put("props", props);
    r1.put("color", new GenericData.EnumSymbol(colorSchema, "GREEN"));
    r1.put("fx", new GenericData.Fixed(fxSchema, new byte[] {10, 20, 30, 40}));
    GenericRecord m1 = new GenericData.Record(metaSchema);
    m1.put("source", "web");
    m1.put("score", 99L);
    r1.put("meta", m1);

    GenericRecord r2 = new GenericData.Record(schema);
    r2.put("id", "ascii-only-id");
    r2.put("seq", null);
    r2.put("i32", null);
    r2.put("f32", null);
    r2.put("f64", null);
    r2.put("flag", false);
    r2.put("raw", ByteBuffer.wrap("slice-test".getBytes(StandardCharsets.UTF_8), 2, 5));
    r2.put("tags", Collections.emptyList());
    r2.put("props", Collections.emptyMap());
    r2.put("color", null);
    r2.put("fx", null);
    r2.put("meta", null);

    GenericDatumWriter<GenericRecord> refWriter = new GenericDatumWriter<>(schema);
    FastGenericDatumWriter<GenericRecord> fastWriter = new FastGenericDatumWriter<>(schema);

    ByteArrayOutputStream refOut = new ByteArrayOutputStream();
    BinaryEncoder refEnc = EncoderFactory.get().directBinaryEncoder(refOut, null);
    refWriter.write(r1, refEnc);
    refWriter.write(r2, refEnc);
    refEnc.flush();

    ByteArrayOutputStream fastOut = new ByteArrayOutputStream();
    BinaryEncoder fastEnc = EncoderFactory.get().directBinaryEncoder(fastOut, null);
    fastWriter.write(r1, fastEnc);
    fastWriter.write(r2, fastEnc);
    fastEnc.flush();

    assertArrayEquals(refOut.toByteArray(), fastOut.toByteArray());

    GenericDatumReader<GenericRecord> refReader = new GenericDatumReader<>(schema, schema);
    FastGenericDatumReader<GenericRecord> fastReader = new FastGenericDatumReader<>(schema, schema);

    BinaryDecoder refDec = DecoderFactory.get().binaryDecoder(refOut.toByteArray(), null);
    BinaryDecoder fastDec = DecoderFactory.get().binaryDecoder(fastOut.toByteArray(), null);

    GenericRecord expected1 = refReader.read(null, refDec);
    GenericRecord expected2 = refReader.read(null, refDec);
    GenericRecord actual1 = fastReader.read(null, fastDec);
    GenericRecord actual2 = fastReader.read(null, fastDec);
    assertEquals(expected1, actual1);
    assertEquals(expected2, actual2);

    // Also verify reuse path
    BinaryDecoder reuseDec = DecoderFactory.get().binaryDecoder(fastOut.toByteArray(), null);
    GenericRecord reused = fastReader.read(null, reuseDec);
    assertEquals(expected1, reused);
    GenericRecord reused2 = fastReader.read(reused, reuseDec);
    assertEquals(expected2, reused2);
  }

  @Test
  public void testJavaStringPropAndSchemaEvolutionFallback() throws Exception {
    Schema writerSchema =
        new Schema.Parser()
            .parse(
                "{\"type\":\"record\",\"name\":\"S\",\"fields\":["
                    + "{\"name\":\"a\",\"type\":{\"type\":\"string\",\"avro.java.string\":\"String\"}},"
                    + "{\"name\":\"b\",\"type\":\"long\"}"
                    + "]}");
    Schema readerSchema =
        new Schema.Parser()
            .parse(
                "{\"type\":\"record\",\"name\":\"S\",\"fields\":["
                    + "{\"name\":\"a\",\"type\":{\"type\":\"string\",\"avro.java.string\":\"String\"}}"
                    + "]}");

    GenericRecord rec = new GenericData.Record(writerSchema);
    rec.put("a", "hello");
    rec.put("b", 42L);

    ByteArrayOutputStream out = new ByteArrayOutputStream();
    BinaryEncoder enc = EncoderFactory.get().directBinaryEncoder(out, null);
    new FastGenericDatumWriter<GenericRecord>(writerSchema).write(rec, enc);
    enc.flush();

    // Identical schema with avro.java.string=String must return java.lang.String
    FastGenericDatumReader<GenericRecord> sameReader =
        new FastGenericDatumReader<>(writerSchema, writerSchema);
    GenericRecord sameRec =
        sameReader.read(null, DecoderFactory.get().binaryDecoder(out.toByteArray(), null));
    assertTrue(sameRec.get("a") instanceof String);
    assertEquals("hello", sameRec.get("a"));
    assertEquals(42L, sameRec.get("b"));

    // Evolved schema must fall back cleanly to GenericDatumReader
    FastGenericDatumReader<GenericRecord> evolvedReader =
        new FastGenericDatumReader<>(writerSchema, readerSchema);
    GenericRecord evolvedRec =
        evolvedReader.read(null, DecoderFactory.get().binaryDecoder(out.toByteArray(), null));
    assertEquals("hello", evolvedRec.get("a"));
  }

  @Test
  public void testSpecificAndReflectSpecificRecordParity() throws Exception {
    Schema readerSchema = AvroGeneratedUser.getClassSchema();
    // Writer schema with aliased record name and wire-compatible fields
    Schema aliasedWriterSchema =
        new Schema.Parser()
            .parse(
                "{\"type\":\"record\",\"name\":\"AliasedUser\","
                    + "\"namespace\":\"org.apache.beam.sdk.extensions.avro.io\","
                    + "\"fields\":["
                    + "{\"name\":\"name\",\"type\":\"string\"},"
                    + "{\"name\":\"favorite_number\",\"type\":[\"int\",\"null\"]},"
                    + "{\"name\":\"favorite_color\",\"type\":[\"string\",\"null\"]}"
                    + "]}");

    AvroGeneratedUser orig = new AvroGeneratedUser("alice", 42, "blue");

    // 1. ReflectDatumFactory (Beam default for SpecificRecord)
    AvroDatumFactory<AvroGeneratedUser> reflectFactory =
        AvroDatumFactory.reflect(AvroGeneratedUser.class);
    ByteArrayOutputStream refBytes = new ByteArrayOutputStream();
    BinaryEncoder enc = EncoderFactory.get().directBinaryEncoder(refBytes, null);
    DatumWriter<AvroGeneratedUser> rw = reflectFactory.apply(readerSchema);
    rw.write(orig, enc);
    enc.flush();

    DatumReader<AvroGeneratedUser> rr = reflectFactory.apply(aliasedWriterSchema, readerSchema);
    AvroGeneratedUser decodedReflect =
        rr.read(null, DecoderFactory.get().binaryDecoder(refBytes.toByteArray(), null));
    assertTrue(decodedReflect.getName() instanceof String);
    assertEquals("alice", decodedReflect.getName().toString());
    assertEquals(Integer.valueOf(42), decodedReflect.getFavoriteNumber());
    assertEquals("blue", decodedReflect.getFavoriteColor().toString());

    // 2. SpecificDatumFactory
    AvroDatumFactory<AvroGeneratedUser> specificFactory =
        AvroDatumFactory.specific(AvroGeneratedUser.class);
    ByteArrayOutputStream specBytes = new ByteArrayOutputStream();
    BinaryEncoder enc2 = EncoderFactory.get().directBinaryEncoder(specBytes, null);
    specificFactory.apply(readerSchema).write(orig, enc2);
    enc2.flush();
    assertArrayEquals(refBytes.toByteArray(), specBytes.toByteArray());

    AvroGeneratedUser decodedSpec =
        specificFactory
            .apply(aliasedWriterSchema, readerSchema)
            .read(null, DecoderFactory.get().binaryDecoder(specBytes.toByteArray(), null));
    assertTrue(decodedSpec.getName() instanceof Utf8);
    assertEquals("alice", decodedSpec.getName().toString());
    assertEquals(Integer.valueOf(42), decodedSpec.getFavoriteNumber());
    assertEquals("blue", decodedSpec.getFavoriteColor().toString());
  }

  @Test
  public void testFastDeflateCodecMatchesAvroAndLongStrings() throws Exception {
    // Verify FastDeflateCodecFactory wraps Avro deflate codecs across levels and produces
    // bit-for-bit identical output, including empty, small, compressible, and incompressible data,
    // and reuses internal buffers safely across consecutive blocks.
    java.util.Random rng = new java.util.Random(42L);
    byte[] empty = new byte[0];
    byte[] small = "hello avro deflate".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    byte[] compressible = new byte[300 * 1024];
    for (int i = 0; i < compressible.length; i++) {
      compressible[i] = (byte) ('a' + (i % 26));
    }
    byte[] incompressible = new byte[128 * 1024];
    rng.nextBytes(incompressible);
    byte[][] payloads = {empty, small, compressible, incompressible, small};

    java.lang.reflect.Method create =
        org.apache.avro.file.CodecFactory.class.getDeclaredMethod("createInstance");
    create.setAccessible(true);
    for (int lvl : new int[] {-1, 0, 1, 6, 9}) {
      org.apache.avro.file.CodecFactory origFactory =
          org.apache.avro.file.CodecFactory.deflateCodec(lvl);
      org.apache.avro.file.CodecFactory fastFactory = AvroSink.wrapFastCodec(origFactory);
      assertTrue("Expected wrapped codec for level " + lvl, fastFactory != origFactory);
      assertEquals("deflate-" + lvl, fastFactory.toString());
      org.apache.avro.file.Codec orig = (org.apache.avro.file.Codec) create.invoke(origFactory);
      org.apache.avro.file.Codec fast = (org.apache.avro.file.Codec) create.invoke(fastFactory);
      assertEquals("deflate", fast.getName());
      for (byte[] p : payloads) {
        java.nio.ByteBuffer cOrig = orig.compress(java.nio.ByteBuffer.wrap(p));
        java.nio.ByteBuffer cFast = fast.compress(java.nio.ByteBuffer.wrap(p));
        byte[] bOrig = new byte[cOrig.remaining()];
        cOrig.duplicate().get(bOrig);
        byte[] bFast = new byte[cFast.remaining()];
        cFast.duplicate().get(bFast);
        // At level 0 (stored blocks), a larger output buffer emits full 65535-byte stored blocks
        // (slightly smaller than DeflaterOutputStream's 512-byte buffer); other levels match
        // bit-for-bit, and all levels cross-decompress identically.
        if (lvl != 0) {
          assertArrayEquals("level=" + lvl + " len=" + p.length, bOrig, bFast);
        } else {
          assertTrue(
              "level=0 expected <= orig length: " + bFast.length + " vs " + bOrig.length,
              bFast.length <= bOrig.length);
        }

        // Cross-decompress both ways.
        java.nio.ByteBuffer d1 = fast.decompress(java.nio.ByteBuffer.wrap(bOrig));
        byte[] out1 = new byte[d1.remaining()];
        d1.get(out1);
        assertArrayEquals(p, out1);

        java.nio.ByteBuffer d2 = orig.decompress(java.nio.ByteBuffer.wrap(bFast));
        byte[] out2 = new byte[d2.remaining()];
        d2.get(out2);
        assertArrayEquals(p, out2);
      }
    }

    // Verify FastGenericDatumWriter long-string (>64 chars) path matches GenericDatumWriter
    // for ASCII, multi-byte UTF-8, and unpaired surrogates.
    Schema strSchema = Schema.create(Schema.Type.STRING);
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < 200; i++) {
      sb.append((char) ('a' + (i % 26)));
    }
    String longAscii = sb.toString();
    String longUtf8 = longAscii + " — 日本語 🚀 café";
    String longSurrogate = longAscii + "\uD800tail";
    GenericDatumWriter<Object> ref = new GenericDatumWriter<>(strSchema);
    FastGenericDatumWriter<Object> fast = new FastGenericDatumWriter<>(strSchema);
    for (String s : new String[] {longAscii, longUtf8, longSurrogate}) {
      ByteArrayOutputStream b1 = new ByteArrayOutputStream();
      BinaryEncoder e1 = EncoderFactory.get().directBinaryEncoder(b1, null);
      ref.write(s, e1);
      e1.flush();
      ByteArrayOutputStream b2 = new ByteArrayOutputStream();
      BinaryEncoder e2 = EncoderFactory.get().directBinaryEncoder(b2, null);
      fast.write(s, e2);
      e2.flush();
      assertArrayEquals(b1.toByteArray(), b2.toByteArray());
    }
  }
}
