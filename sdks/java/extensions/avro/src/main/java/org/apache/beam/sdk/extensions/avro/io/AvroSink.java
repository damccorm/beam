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

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.io.Serializable;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.zip.CRC32;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;
import org.apache.avro.Schema;
import org.apache.avro.file.Codec;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileConstants;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.EncoderFactory;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.io.Compression;
import org.apache.beam.sdk.io.FileBasedSink;
import org.apache.beam.sdk.io.fs.ResourceId;
import org.apache.beam.sdk.options.ValueProvider;
import org.apache.beam.sdk.util.MimeTypes;
import org.checkerframework.checker.nullness.qual.Nullable;

/** A {@link FileBasedSink} for Avro files. */
public class AvroSink<UserT, DestinationT, OutputT>
    extends FileBasedSink<UserT, DestinationT, OutputT> {
  private final Class<OutputT> type;
  private final int syncInterval;

  @FunctionalInterface
  public interface DatumWriterFactory<T> extends Serializable {
    DatumWriter<T> apply(Schema writer);
  }

  AvroSink(
      Class<OutputT> type,
      ValueProvider<ResourceId> outputPrefix,
      DynamicAvroDestinations<UserT, DestinationT, OutputT> dynamicDestinations,
      int syncInterval) {
    // Avro handles compression internally using the codec.
    super(outputPrefix, dynamicDestinations, Compression.UNCOMPRESSED);
    this.type = type;
    this.syncInterval = syncInterval;
  }

  @Override
  public DynamicAvroDestinations<UserT, DestinationT, OutputT> getDynamicDestinations() {
    return (DynamicAvroDestinations<UserT, DestinationT, OutputT>) super.getDynamicDestinations();
  }

  @Override
  public WriteOperation<DestinationT, OutputT> createWriteOperation() {
    return new AvroWriteOperation<>(type, this, syncInterval);
  }

  /** A {@link WriteOperation WriteOperation} for Avro files. */
  private static class AvroWriteOperation<DestinationT, OutputT>
      extends WriteOperation<DestinationT, OutputT> {
    private final Class<OutputT> type;
    private final DynamicAvroDestinations<?, DestinationT, OutputT> dynamicDestinations;
    private final int syncInterval;

    private AvroWriteOperation(
        Class<OutputT> type, AvroSink<?, DestinationT, OutputT> sink, int syncInterval) {
      super(sink);
      this.type = type;
      this.dynamicDestinations = sink.getDynamicDestinations();
      this.syncInterval = syncInterval;
    }

    @Override
    public Writer<DestinationT, OutputT> createWriter() throws Exception {
      return new AvroWriter<>(type, this, dynamicDestinations, syncInterval);
    }
  }

  /** A {@link Writer Writer} for Avro files. */
  private static class AvroWriter<DestinationT, OutputT> extends Writer<DestinationT, OutputT> {

    private static final int OUTPUT_BUFFER_SIZE = 256 * 1024;
    private final Class<OutputT> type;
    // Initialized in prepareWrite
    private @Nullable DataFileWriter<OutputT> dataFileWriter;
    private @Nullable FastAvroOcfWriter<OutputT> fastOcfWriter;
    private @Nullable ChannelBufferedOutputStream bufferedOut;
    private final DynamicAvroDestinations<?, DestinationT, OutputT> dynamicDestinations;
    private final int syncInterval;

    /**
     * Unsynchronized non-closing buffered {@link java.io.OutputStream} that writes directly to a
     * {@link WritableByteChannel} without per-write monitor locks or intermediate {@code
     * Channels.newOutputStream} wrapping.
     */
    private static final class ChannelBufferedOutputStream extends java.io.OutputStream {
      private final WritableByteChannel channel;
      private final byte[] buf;
      private final ByteBuffer bb;
      private int pos = 0;

      ChannelBufferedOutputStream(WritableByteChannel channel, int size) {
        this.channel = channel;
        this.buf = new byte[size];
        this.bb = ByteBuffer.wrap(this.buf);
      }

      private void flushBuffer() throws IOException {
        if (pos > 0) {
          bb.clear();
          bb.limit(pos);
          while (bb.hasRemaining()) {
            channel.write(bb);
          }
          pos = 0;
        }
      }

      @Override
      public void write(int b) throws IOException {
        if (pos >= buf.length) {
          flushBuffer();
        }
        buf[pos++] = (byte) b;
      }

      @Override
      public void write(byte[] b, int off, int len) throws IOException {
        if (len <= 0) {
          return;
        }
        if (len <= buf.length - pos) {
          System.arraycopy(b, off, buf, pos, len);
          pos += len;
          return;
        }
        flushBuffer();
        if (len >= buf.length) {
          ByteBuffer src = ByteBuffer.wrap(b, off, len);
          while (src.hasRemaining()) {
            channel.write(src);
          }
        } else {
          System.arraycopy(b, off, buf, 0, len);
          pos = len;
        }
      }

      @Override
      public void flush() throws IOException {
        flushBuffer();
      }

      @Override
      public void close() throws IOException {
        flushBuffer();
      }
    }

    public AvroWriter(
        Class<OutputT> type,
        WriteOperation<DestinationT, OutputT> writeOperation,
        DynamicAvroDestinations<?, DestinationT, OutputT> dynamicDestinations,
        int syncInterval) {
      super(writeOperation, MimeTypes.BINARY);
      this.type = type;
      this.dynamicDestinations = dynamicDestinations;
      this.syncInterval = syncInterval;
    }

    @SuppressWarnings("deprecation") // uses internal test functionality.
    @Override
    protected void prepareWrite(WritableByteChannel channel) throws Exception {
      DestinationT destination = getDestination();
      CodecFactory codec = dynamicDestinations.getCodec(destination);
      Schema schema = dynamicDestinations.getSchema(destination);
      Map<String, Object> metadata = dynamicDestinations.getMetadata(destination);
      DatumWriter<OutputT> datumWriter =
          Optional.ofNullable(dynamicDestinations.getDatumWriterFactory(destination))
              .orElse(AvroDatumFactory.of(type))
              .apply(schema);

      CodecFactory wrappedCodec = wrapFastCodec(codec);
      ChannelBufferedOutputStream bos = new ChannelBufferedOutputStream(channel, OUTPUT_BUFFER_SIZE);
      FastAvroOcfWriter<OutputT> fastWriter =
          tryCreateFastOcfWriter(datumWriter, wrappedCodec, schema, metadata, syncInterval, bos);
      if (fastWriter != null) {
        bufferedOut = bos;
        fastOcfWriter = fastWriter;
        return;
      }

      DataFileWriter<OutputT> writer =
          new DataFileWriter<>(datumWriter).setCodec(wrappedCodec);
      writer.setFlushOnEveryBlock(false);
      for (Map.Entry<String, Object> entry : metadata.entrySet()) {
        Object v = entry.getValue();
        if (v instanceof String) {
          writer.setMeta(entry.getKey(), (String) v);
        } else if (v instanceof Long) {
          writer.setMeta(entry.getKey(), (Long) v);
        } else if (v instanceof byte[]) {
          writer.setMeta(entry.getKey(), (byte[]) v);
        } else {
          throw new IllegalStateException(
              "Metadata value type must be one of String, Long, or byte[]. Found "
                  + v.getClass().getSimpleName());
        }
      }
      writer.setSyncInterval(syncInterval);
      writer.create(schema, bos);
      bufferedOut = bos;
      dataFileWriter = writer;
    }

    @Override
    public void write(OutputT value) throws Exception {
      FastAvroOcfWriter<OutputT> fw = fastOcfWriter;
      if (fw != null) {
        fw.append(value);
        return;
      }
      dataFileWriter().append(value);
    }

    @Override
    protected void finishWrite() throws Exception {
      FastAvroOcfWriter<OutputT> fw = fastOcfWriter;
      if (fw != null) {
        fw.close();
        fastOcfWriter = null;
      }
      DataFileWriter<OutputT> w = dataFileWriter;
      if (w != null) {
        w.close();
        dataFileWriter = null;
      }
      ChannelBufferedOutputStream bos = bufferedOut;
      if (bos != null) {
        bos.flush();
        bufferedOut = null;
      }
    }

    private DataFileWriter<OutputT> dataFileWriter() {
      return checkStateNotNull(dataFileWriter, "prepareWrite() has not been called");
    }
  }

  /**
   * Returns a buffer-reusing Snappy {@link CodecFactory} when Snappy is available on the classpath,
   * or {@link CodecFactory#nullCodec()} otherwise.
   */
  public static CodecFactory fastSnappyCodecOrNull() {
    return FastSnappyCodecFactory.snappyOrNull();
  }

  /** Returns a fresh double-buffered Snappy {@link Codec} for {@link AvroSource}, or null. */
  static @Nullable Codec newFastSnappyCodec() {
    if (FastSnappyCodecFactory.UNCOMPRESS == null
        || FastSnappyCodecFactory.UNCOMPRESSED_LENGTH == null) {
      return null;
    }
    return FastSnappyCodecFactory.INSTANCE.createInstance();
  }

  /**
   * Wraps standard Avro Snappy/Deflate {@link CodecFactory} instances with buffer-reusing,
   * single-JNI-call-per-block equivalents that emit wire-compatible Avro blocks.
   */
  static CodecFactory wrapFastCodec(CodecFactory codec) {
    CodecFactory wrapped = FastSnappyCodecFactory.wrapIfSnappy(codec);
    if (wrapped != codec) {
      return wrapped;
    }
    return FastDeflateCodecFactory.wrapIfDeflate(codec);
  }

  /**
   * Returns an unsynchronized, non-closing buffered {@link java.io.OutputStream} writing directly
   * to {@code channel}.
   */
  static java.io.OutputStream newBufferedChannelOutputStream(
      WritableByteChannel channel, int size) {
    return new AvroWriter.ChannelBufferedOutputStream(channel, size);
  }

  private static final int MAX_FAST_OCF_SYNC_INTERVAL = 16 * 1024 * 1024;
  private static final SecureRandom SYNC_RNG = new SecureRandom();

  /**
   * Creates a {@link FastAvroOcfWriter} when {@code datumWriter} is an exact {@link
   * FastGenericDatumWriter} with a compiled {@code NodeSpec} and {@code wrappedCodec} is {@code
   * null}, {@code FastSnappyCodecFactory}, or {@code FastDeflateCodecFactory}; otherwise returns
   * {@code null} so the caller falls back to {@link DataFileWriter}.
   */
  @Internal
  public static <T> @Nullable FastAvroOcfWriter<T> tryCreateFastOcfWriter(
      DatumWriter<T> datumWriter,
      CodecFactory wrappedCodec,
      Schema schema,
      Map<String, Object> metadata,
      int syncInterval,
      OutputStream out)
      throws IOException {
    if (datumWriter.getClass() != FastGenericDatumWriter.class) {
      return null;
    }
    if (syncInterval < 32 || syncInterval > MAX_FAST_OCF_SYNC_INTERVAL) {
      return null;
    }
    FastGenericDatumWriter<T> fastWriter = (FastGenericDatumWriter<T>) datumWriter;
    fastWriter.setSchema(schema);
    FastGenericDatumWriter.NodeSpec spec = fastWriter.getCompiledSpec();
    if (spec == null) {
      return null;
    }
    @Nullable Codec codec;
    String codecName;
    if (wrappedCodec instanceof FastSnappyCodecFactory) {
      codec = ((FastSnappyCodecFactory) wrappedCodec).createInstance();
      codecName = DataFileConstants.SNAPPY_CODEC;
    } else if (wrappedCodec instanceof FastDeflateCodecFactory) {
      codec = ((FastDeflateCodecFactory) wrappedCodec).createInstance();
      codecName = DataFileConstants.DEFLATE_CODEC;
    } else if (wrappedCodec != null
        && DataFileConstants.NULL_CODEC.equals(wrappedCodec.toString())
        && wrappedCodec.getClass().getName().startsWith("org.apache.avro.file.")) {
      codec = null;
      codecName = DataFileConstants.NULL_CODEC;
    } else {
      return null;
    }
    Map<String, Object> meta = metadata != null ? metadata : Collections.emptyMap();
    for (Map.Entry<String, Object> entry : meta.entrySet()) {
      String k = entry.getKey();
      Object v = entry.getValue();
      if (k == null || k.startsWith("avro.")) {
        return null;
      }
      if (!(v instanceof String) && !(v instanceof Long) && !(v instanceof byte[])) {
        return null;
      }
    }
    return new FastAvroOcfWriter<>(fastWriter, spec, codec, codecName, schema, meta, syncInterval, out);
  }

  /**
   * Unsynchronized Avro Object Container File (OCF v1) writer that encodes records directly into a
   * single {@link FastGenericDatumWriter.FastAvroBuffer}, eliminating {@link DataFileWriter}'s
   * per-record {@code ThreadLocal} lookup, intermediate {@code DirectBinaryEncoder} copy, and
   * synchronized {@code ByteArrayOutputStream.write}/{@code size} calls.
   */
  @Internal
  public static final class FastAvroOcfWriter<T> implements Closeable {
    private final FastGenericDatumWriter<T> fallbackWriter;
    private final FastGenericDatumWriter.NodeSpec spec;
    private final @Nullable Codec codec;
    private final int syncInterval;
    private final OutputStream out;
    private final byte[] sync = new byte[DataFileConstants.SYNC_SIZE];
    private final byte[] varintBuf = new byte[10];
    private final FastGenericDatumWriter.FastAvroBuffer blockBuf;
    private long blockCount = 0;
    private boolean closed = false;

    FastAvroOcfWriter(
        FastGenericDatumWriter<T> fallbackWriter,
        FastGenericDatumWriter.NodeSpec spec,
        @Nullable Codec codec,
        String codecName,
        Schema schema,
        Map<String, Object> metadata,
        int syncInterval,
        OutputStream out)
        throws IOException {
      this.fallbackWriter = fallbackWriter;
      this.spec = spec;
      this.codec = codec;
      this.syncInterval = syncInterval;
      this.out = out;
      int maxBuf = Math.max(syncInterval * 2, 4 * 1024 * 1024);
      int initBuf = Math.min(syncInterval + 16 * 1024, maxBuf);
      this.blockBuf = new FastGenericDatumWriter.FastAvroBuffer(initBuf, maxBuf);
      SYNC_RNG.nextBytes(sync);
      writeHeader(schema, codecName, metadata);
    }

    private void writeHeader(Schema schema, String codecName, Map<String, Object> metadata)
        throws IOException {
      out.write(DataFileConstants.MAGIC);
      BinaryEncoder enc = EncoderFactory.get().directBinaryEncoder(out, null);
      enc.writeMapStart();
      enc.setItemCount(2L + metadata.size());
      enc.startItem();
      enc.writeString(DataFileConstants.SCHEMA);
      enc.writeBytes(schema.toString().getBytes(StandardCharsets.UTF_8));
      enc.startItem();
      enc.writeString(DataFileConstants.CODEC);
      enc.writeBytes(codecName.getBytes(StandardCharsets.UTF_8));
      for (Map.Entry<String, Object> entry : metadata.entrySet()) {
        enc.startItem();
        enc.writeString(entry.getKey());
        Object v = entry.getValue();
        byte[] valBytes;
        if (v instanceof String) {
          valBytes = ((String) v).getBytes(StandardCharsets.UTF_8);
        } else if (v instanceof Long) {
          valBytes = Long.toString((Long) v).getBytes(StandardCharsets.UTF_8);
        } else {
          valBytes = (byte[]) v;
        }
        enc.writeBytes(valBytes);
      }
      enc.writeMapEnd();
      enc.flush();
      out.write(sync);
    }

    public void append(T datum) throws IOException {
      int savedPos = blockBuf.pos;
      boolean ok;
      try {
        ok = FastGenericDatumWriter.encodeNode(blockBuf, spec, datum);
      } catch (RuntimeException e) {
        blockBuf.pos = savedPos;
        throw e;
      }
      if (ok) {
        blockCount++;
        if (blockBuf.pos >= syncInterval) {
          writeBlock();
        }
        return;
      }
      blockBuf.pos = savedPos;
      appendFallback(datum);
    }

    private void appendFallback(T datum) throws IOException {
      if (blockCount > 0) {
        writeBlock();
      }
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      BinaryEncoder enc = EncoderFactory.get().directBinaryEncoder(baos, null);
      fallbackWriter.write(datum, enc);
      enc.flush();
      byte[] raw = baos.toByteArray();
      writeRawBlock(1L, raw, raw.length);
    }

    private void writeBlock() throws IOException {
      if (blockCount == 0) {
        return;
      }
      writeRawBlock(blockCount, blockBuf.bytes, blockBuf.pos);
      blockBuf.reset();
      blockCount = 0;
    }

    private void writeRawBlock(long count, byte[] raw, int rawLen) throws IOException {
      writeZigZagVarint(count);
      if (codec == null) {
        writeZigZagVarint(rawLen);
        out.write(raw, 0, rawLen);
      } else {
        ByteBuffer comp = codec.compress(ByteBuffer.wrap(raw, 0, rawLen));
        int len = comp.remaining();
        writeZigZagVarint(len);
        if (comp.hasArray()) {
          out.write(comp.array(), comp.arrayOffset() + comp.position(), len);
        } else {
          byte[] tmp = new byte[len];
          comp.get(tmp);
          out.write(tmp);
        }
      }
      out.write(sync);
    }

    private void writeZigZagVarint(long n) throws IOException {
      long u = (n << 1) ^ (n >> 63);
      int p = 0;
      byte[] b = varintBuf;
      while ((u & ~0x7FL) != 0L) {
        b[p++] = (byte) ((u & 0x7FL) | 0x80L);
        u >>>= 7;
      }
      b[p++] = (byte) u;
      out.write(b, 0, p);
    }

    @Override
    public void close() throws IOException {
      if (!closed) {
        closed = true;
        writeBlock();
        out.flush();
        out.close();
      }
    }
  }

  /**
   * Per-writer buffer-reusing Snappy {@link CodecFactory} that produces bit-for-bit identical Avro
   * Snappy blocks (Snappy payload + big-endian CRC32 trailer) while eliminating per-block {@link
   * ByteBuffer#allocate(int)} churn inside {@link DataFileWriter}.
   */
  private static final class FastSnappyCodecFactory extends CodecFactory {
    private static final int MAX_REUSE_BYTES = 4 * 1024 * 1024;
    private static final @Nullable MethodHandle MAX_COMPRESSED_LENGTH;
    private static final @Nullable MethodHandle COMPRESS;
    private static final @Nullable MethodHandle UNCOMPRESSED_LENGTH;
    private static final @Nullable MethodHandle UNCOMPRESS;
    private static final FastSnappyCodecFactory INSTANCE = new FastSnappyCodecFactory();

    static {
      MethodHandle mMax = null;
      MethodHandle mComp = null;
      MethodHandle mUncompLen = null;
      MethodHandle mUncomp = null;
      try {
        Class<?> snappyCls = Class.forName("org.xerial.snappy.Snappy");
        MethodHandles.Lookup lookup = MethodHandles.publicLookup();
        mMax =
            lookup.findStatic(
                snappyCls, "maxCompressedLength", MethodType.methodType(int.class, int.class));
        mComp =
            lookup.findStatic(
                snappyCls,
                "compress",
                MethodType.methodType(
                    int.class, byte[].class, int.class, int.class, byte[].class, int.class));
        mUncompLen =
            lookup.findStatic(
                snappyCls,
                "uncompressedLength",
                MethodType.methodType(int.class, byte[].class, int.class, int.class));
        mUncomp =
            lookup.findStatic(
                snappyCls,
                "uncompress",
                MethodType.methodType(
                    int.class, byte[].class, int.class, int.class, byte[].class, int.class));
      } catch (Throwable ignored) {
        mMax = null;
        mComp = null;
        mUncompLen = null;
        mUncomp = null;
      }
      MAX_COMPRESSED_LENGTH = mMax;
      COMPRESS = mComp;
      UNCOMPRESSED_LENGTH = mUncompLen;
      UNCOMPRESS = mUncomp;
    }

    static CodecFactory snappyOrNull() {
      return MAX_COMPRESSED_LENGTH != null ? INSTANCE : CodecFactory.nullCodec();
    }

    static CodecFactory wrapIfSnappy(CodecFactory codec) {
      if (MAX_COMPRESSED_LENGTH != null
          && codec != null
          && "snappy".equals(codec.toString())
          && codec.getClass().getName().startsWith("org.apache.avro.file.")) {
        return INSTANCE;
      }
      return codec;
    }

    @Override
    protected Codec createInstance() {
      return new FastSnappyCodec();
    }

    private static final class FastSnappyCodec extends Codec {
      private final CRC32 crc32 = new CRC32();
      private @Nullable ByteBuffer compressBuf;
      private @Nullable ByteBuffer decompressBuf;
      private @Nullable ByteBuffer decompressBufAlt;

      @Override
      public String getName() {
        return "snappy";
      }

      @Override
      public ByteBuffer compress(ByteBuffer in) throws IOException {
        try {
          int offset = in.arrayOffset() + in.position();
          int len = in.remaining();
          int needed = (int) checkStateNotNull(MAX_COMPRESSED_LENGTH).invokeExact(len) + 4;
          ByteBuffer out;
          if (needed <= MAX_REUSE_BYTES) {
            out = compressBuf;
            if (out == null || out.capacity() < needed) {
              int cap =
                  out == null
                      ? Math.max(needed, 128 * 1024)
                      : Math.max(needed, out.capacity() * 2);
              if (cap > MAX_REUSE_BYTES) {
                cap = MAX_REUSE_BYTES;
              }
              out = ByteBuffer.allocate(cap);
              compressBuf = out;
            } else {
              out.clear();
            }
          } else {
            out = ByteBuffer.allocate(needed);
          }
          byte[] inArr = in.array();
          int size =
              (int)
                  checkStateNotNull(COMPRESS)
                      .invokeExact(inArr, offset, len, out.array(), 0);
          crc32.reset();
          crc32.update(inArr, offset, len);
          out.putInt(size, (int) crc32.getValue());
          out.limit(size + 4);
          return out;
        } catch (IOException e) {
          throw e;
        } catch (Throwable t) {
          throw new IOException("FastSnappyCodec compress failed", t);
        }
      }

      @Override
      @SuppressWarnings("ByteBufferBackingArray") // decompressBuf/Alt are always ByteBuffer.allocate
      public ByteBuffer decompress(ByteBuffer in) throws IOException {
        try {
          int offset = in.arrayOffset() + in.position();
          int compLen = in.remaining() - 4;
          byte[] inArr = in.array();
          int uncompLen =
              (int) checkStateNotNull(UNCOMPRESSED_LENGTH).invokeExact(inArr, offset, compLen);
          ByteBuffer out;
          if (uncompLen <= MAX_REUSE_BYTES) {
            out = decompressBuf;
            // DataFileStream.nextRawBlock() reuses the previous decompressed block's backing array
            // as the next compressed input buffer, so ping-pong between two buffers to avoid
            // aliasing inArr and out.array() inside Snappy.uncompress.
            if (out != null && out.array() == inArr) {
              out = decompressBufAlt;
              decompressBufAlt = decompressBuf;
              decompressBuf = out;
            }
            if (out == null || out.capacity() < uncompLen) {
              int cap =
                  out == null
                      ? Math.max(uncompLen, 128 * 1024)
                      : Math.max(uncompLen, out.capacity() * 2);
              if (cap > MAX_REUSE_BYTES) {
                cap = MAX_REUSE_BYTES;
              }
              out = ByteBuffer.allocate(cap);
              decompressBuf = out;
            } else {
              out.clear();
            }
          } else {
            out = ByteBuffer.allocate(uncompLen);
          }
          int size =
              (int)
                  checkStateNotNull(UNCOMPRESS)
                      .invokeExact(inArr, offset, compLen, out.array(), 0);
          out.limit(size);
          crc32.reset();
          crc32.update(out.array(), 0, size);
          if (in.getInt(in.limit() - 4) != (int) crc32.getValue()) {
            throw new IOException("Checksum failure");
          }
          return out;
        } catch (IOException e) {
          throw e;
        } catch (Throwable t) {
          throw new IOException("FastSnappyCodec decompress failed", t);
        }
      }

      @Override
      public int hashCode() {
        return getName().hashCode();
      }

      @Override
      public boolean equals(@Nullable Object obj) {
        return this == obj || (obj != null && getClass() == obj.getClass());
      }
    }
  }

  /**
   * Per-writer buffer-reusing Deflate {@link CodecFactory} that produces RFC 1951-compatible raw
   * deflate ({@code nowrap=true}) Avro blocks while avoiding Avro's per-block {@code
   * NonCopyingByteArrayOutputStream(8192)} doubling and 512-byte {@code DeflaterOutputStream}
   * buffer (which triggers 100+ JNI transitions per block).
   */
  private static final class FastDeflateCodecFactory extends CodecFactory {
    private static final int MAX_REUSE_BYTES = 4 * 1024 * 1024;
    private static final byte[] DUMMY_BYTE = new byte[1];
    private static final FastDeflateCodecFactory[] INSTANCES = new FastDeflateCodecFactory[11];

    static {
      for (int lvl = -1; lvl <= 9; lvl++) {
        INSTANCES[lvl + 1] = new FastDeflateCodecFactory(lvl);
      }
    }

    private final int compressionLevel;

    private FastDeflateCodecFactory(int compressionLevel) {
      this.compressionLevel = compressionLevel;
    }

    static CodecFactory wrapIfDeflate(CodecFactory codec) {
      if (codec == null
          || !"org.apache.avro.file.DeflateCodec$Option".equals(codec.getClass().getName())) {
        return codec;
      }
      String desc = codec.toString();
      if (desc.startsWith("deflate-")) {
        try {
          int lvl = Integer.parseInt(desc.substring("deflate-".length()));
          if (lvl >= -1 && lvl <= 9) {
            return INSTANCES[lvl + 1];
          }
        } catch (NumberFormatException ignored) {
          // Fall through to original codec.
        }
      }
      return codec;
    }

    @Override
    protected Codec createInstance() {
      return new FastDeflateCodec(compressionLevel);
    }

    private static final class FastDeflateCodec extends Codec {
      private final int compressionLevel;
      private @Nullable Deflater deflater;
      private @Nullable Inflater inflater;
      private byte @Nullable [] compressBuf;
      private byte @Nullable [] decompressBuf;

      FastDeflateCodec(int compressionLevel) {
        this.compressionLevel = compressionLevel;
      }

      @Override
      public String getName() {
        return "deflate";
      }

      @Override
      public ByteBuffer compress(ByteBuffer in) throws IOException {
        int len = in.remaining();
        byte[] inArr;
        int offset;
        if (in.hasArray()) {
          inArr = in.array();
          offset = in.arrayOffset() + in.position();
        } else {
          inArr = new byte[len];
          in.duplicate().get(inArr);
          offset = 0;
        }
        Deflater d = deflater;
        if (d == null) {
          d = new Deflater(compressionLevel, true);
          deflater = d;
        } else {
          d.reset();
        }
        // Standard zlib deflateBound estimate so compression finishes in a single JNI call.
        int bound = len + (len >>> 12) + (len >>> 14) + (len >>> 25) + 64;
        byte[] out;
        if (bound <= MAX_REUSE_BYTES) {
          out = compressBuf;
          if (out == null || out.length < bound) {
            int cap = out == null ? Math.max(bound, 128 * 1024) : Math.max(bound, out.length * 2);
            if (cap > MAX_REUSE_BYTES) {
              cap = MAX_REUSE_BYTES;
            }
            out = new byte[cap];
            compressBuf = out;
          }
        } else {
          out = new byte[bound];
        }
        d.setInput(inArr, offset, len);
        d.finish();
        int pos = 0;
        while (!d.finished()) {
          if (pos == out.length) {
            out = Arrays.copyOf(out, out.length + Math.max(4096, out.length >>> 1));
            if (out.length <= MAX_REUSE_BYTES) {
              compressBuf = out;
            }
          }
          int n = d.deflate(out, pos, out.length - pos);
          if (n == 0 && !d.finished()) {
            out = Arrays.copyOf(out, out.length + Math.max(4096, out.length >>> 1));
            if (out.length <= MAX_REUSE_BYTES) {
              compressBuf = out;
            }
          } else {
            pos += n;
          }
        }
        return ByteBuffer.wrap(out, 0, pos);
      }

      @Override
      public ByteBuffer decompress(ByteBuffer in) throws IOException {
        int len = in.remaining();
        byte[] inArr;
        int offset;
        if (in.hasArray()) {
          inArr = in.array();
          offset = in.arrayOffset() + in.position();
        } else {
          inArr = new byte[len];
          in.duplicate().get(inArr);
          offset = 0;
        }
        Inflater inf = inflater;
        if (inf == null) {
          inf = new Inflater(true);
          inflater = inf;
        } else {
          inf.reset();
        }
        int initCap = Math.max(len * 2, 64 * 1024);
        byte[] out;
        if (initCap <= MAX_REUSE_BYTES) {
          out = decompressBuf;
          if (out == null || out.length < initCap) {
            out = new byte[initCap];
            decompressBuf = out;
          }
        } else {
          out = new byte[initCap];
        }
        inf.setInput(inArr, offset, len);
        int pos = 0;
        boolean dummyFed = false;
        try {
          while (!inf.finished()) {
            if (pos == out.length) {
              out = Arrays.copyOf(out, out.length * 2);
              if (out.length <= MAX_REUSE_BYTES) {
                decompressBuf = out;
              }
            }
            int n = inf.inflate(out, pos, out.length - pos);
            if (n == 0) {
              if (inf.finished()) {
                break;
              }
              if (inf.needsDictionary()) {
                throw new IOException("Truncated or invalid deflate block");
              }
              if (inf.needsInput()) {
                // Inflater(nowrap=true) may require a single trailing dummy byte per zlib contract.
                if (!dummyFed) {
                  inf.setInput(DUMMY_BYTE, 0, 1);
                  dummyFed = true;
                  continue;
                }
                throw new IOException("Truncated or invalid deflate block");
              }
              out = Arrays.copyOf(out, out.length * 2);
              if (out.length <= MAX_REUSE_BYTES) {
                decompressBuf = out;
              }
            } else {
              pos += n;
            }
          }
        } catch (DataFormatException e) {
          throw new IOException("Failed to inflate Avro deflate block", e);
        }
        return ByteBuffer.wrap(out, 0, pos);
      }

      @Override
      public int hashCode() {
        return 31 * getName().hashCode() + compressionLevel;
      }

      @Override
      public boolean equals(@Nullable Object obj) {
        if (this == obj) {
          return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
          return false;
        }
        return compressionLevel == ((FastDeflateCodec) obj).compressionLevel;
      }

      @Override
      public String toString() {
        return getName() + "-" + compressionLevel;
      }
    }
  }
}
