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

import static java.lang.String.format;
import static org.apache.parquet.Preconditions.checkArgument;
import static org.apache.parquet.Preconditions.checkNotNull;
import static org.apache.parquet.hadoop.ParquetFileWriter.Mode.OVERWRITE;

import com.google.auto.value.AutoValue;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import java.io.BufferedOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.SeekableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.specific.SpecificData;
import org.apache.beam.sdk.coders.CannotProvideCoderException;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;
import org.apache.beam.sdk.extensions.avro.schemas.utils.AvroUtils;
import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.io.FileIO.ReadableFile;
import org.apache.beam.sdk.io.hadoop.SerializableConfiguration;
import org.apache.beam.sdk.io.parquet.ParquetIO.ReadFiles.SplitReadFn;
import org.apache.beam.sdk.io.range.OffsetRange;
import org.apache.beam.sdk.options.ValueProvider;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.transforms.splittabledofn.OffsetRangeTracker;
import org.apache.beam.sdk.transforms.splittabledofn.RestrictionTracker;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.HadoopReadOptions;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.avro.AvroReadSupport;
import org.apache.parquet.bytes.ByteBufferAllocator;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.compression.CompressionCodecFactory;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.compat.FilterCompat.Filter;
import org.apache.parquet.hadoop.CodecFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.api.InitContext;
import org.apache.parquet.hadoop.api.ReadSupport;
import org.apache.parquet.hadoop.codec.ZstandardCodec;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.FileMetaData;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.io.api.RecordMaterializer;
import org.apache.parquet.schema.MessageType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * IO to read and write Parquet files.
 *
 * <h3>Reading Parquet files</h3>
 *
 * <p>{@link ParquetIO} source returns a {@link PCollection} for Parquet files. The elements in the
 * {@link PCollection} are Avro {@link GenericRecord}.
 *
 * <p>To configure the {@link Read}, you have to provide the file patterns (from) of the Parquet
 * files and the schema.
 *
 * <p>For example:
 *
 * <pre>{@code
 * PCollection<GenericRecord> records = pipeline.apply(ParquetIO.read(SCHEMA).from("/foo/bar"));
 * ...
 * }</pre>
 *
 * <p>As {@link Read} is based on {@link FileIO}, it supports any filesystem (hdfs, ...).
 *
 * <p>When using schemas created via reflection, it may be useful to generate {@link GenericRecord}
 * instances rather than instances of the class associated with the schema. {@link Read} and {@link
 * ReadFiles} provide {@link ParquetIO.Read#withAvroDataModel(GenericData)} allowing implementations
 * to set the data model associated with the {@link AvroParquetReader}
 *
 * <p>For more advanced use cases, like reading each file in a {@link PCollection} of {@link
 * ReadableFile}, use the {@link ReadFiles} transform.
 *
 * <p>For example:
 *
 * <pre>{@code
 * PCollection<FileIO.ReadableFile> files = pipeline
 *   .apply(FileIO.match().filepattern(options.getInputFilepattern())
 *   .apply(FileIO.readMatches());
 *
 * PCollection<GenericRecord> output = files.apply(ParquetIO.readFiles(SCHEMA));
 * }</pre>
 *
 * <p>ParquetIO leverages splittable reading by using Splittable DoFn. It initially splits the files
 * into the blocks of 64MB and may dynamically split further for higher read efficiency.
 *
 * <p>Reading with projection can be configured directly on the underlying Parquet reader via the
 * upstream {@link AvroReadSupport} API and passed to {@link Read#withConfiguration(Configuration)}.
 * Splittable reading is enabled when reading with projection. Partial reading decreases reading
 * time due to partial processing and partial encoding; the improvement depends on the relative
 * position of the columns because data for each column in a row is stored interleaved.
 *
 * <pre>{@code
 * Configuration conf = new Configuration();
 * AvroReadSupport.setAvroReadSchema(conf, SCHEMA);
 * AvroReadSupport.setRequestedProjection(conf, PROJECTION_SCHEMA);
 *
 * PCollection<GenericRecord> records =
 *   pipeline.apply(ParquetIO.read(SCHEMA).from("/foo/bar").withConfiguration(conf));
 * }</pre>
 *
 * <p>The {@link Read#withProjection(Schema, Schema)} and {@link ReadFiles#withProjection(Schema,
 * Schema)} helpers are deprecated in favor of the approach shown above; see their Javadoc for
 * details.
 *
 * <h3>Reading records of an unknown schema</h3>
 *
 * <p>To read records from files whose schema is unknown at pipeline construction time or differs
 * between files, use {@link #parseGenericRecords(SerializableFunction)} - in this case, you will
 * need to specify a parsing function for converting each {@link GenericRecord} into a value of your
 * custom type.
 *
 * <p>For example:
 *
 * <pre>{@code
 * Pipeline p = ...;
 *
 * PCollection<Foo> records =
 *     p.apply(
 *       ParquetIO.parseGenericRecords(
 *           new SerializableFunction<GenericRecord, Foo>() {
 *               public Foo apply(GenericRecord record) {
 *                   // If needed, access the schema of the record using record.getSchema()
 *                   return ...;
 *               }
 *           })
 *           .from(...));
 *
 * // For reading from files
 *  PCollection<FileIO.ReadableFile> files = p.apply(...);
 *
 *  PCollection<Foo> records =
 *     files
 *       .apply(
 *           ParquetIO.parseFilesGenericRecords(
 *               new SerializableFunction<GenericRecord, Foo>() {
 *                   public Foo apply(GenericRecord record) {
 *                       // If needed, access the schema of the record using record.getSchema()
 *                       return ...;
 *                   }
 *           }));
 * }</pre>
 *
 * <h3>Inferring Beam schemas from Parquet files</h3>
 *
 * <p>If you want to use SQL or schema based operations on an Parquet-based PCollection, you must
 * configure the read transform to infer the Beam schema and automatically setup the Beam related
 * coders by doing:
 *
 * <pre>{@code
 * PCollection<GenericRecord> parquetRecords =
 *   p.apply(ParquetIO.read(...).from(...).withBeamSchemas(true));
 * }</pre>
 *
 * You can also use it when reading a list of filenams from a {@code PCollection<String>}:
 *
 * <pre>{@code
 * PCollection<String> filePatterns = p.apply(...);
 *
 * PCollection<GenericRecord> parquetRecords =
 *   filePatterns
 *     .apply(ParquetIO.readFiles(...).withBeamSchemas(true));
 * }</pre>
 *
 * <h3>Writing Parquet files</h3>
 *
 * <p>{@link ParquetIO.Sink} allows you to write a {@link PCollection} of {@link GenericRecord} into
 * a Parquet file. It can be used with the general-purpose {@link FileIO} transforms with
 * FileIO.write/writeDynamic specifically.
 *
 * <p>By default, {@link ParquetIO.Sink} produces output files that are compressed using the {@link
 * org.apache.parquet.format.CompressionCodec#SNAPPY}. This default can be changed or overridden
 * using {@link ParquetIO.Sink#withCompressionCodec(CompressionCodecName)}.
 *
 * <p>For example:
 *
 * <pre>{@code
 * pipeline
 *   .apply(...) // PCollection<GenericRecord>
 *   .apply(FileIO
 *     .<GenericRecord>write()
 *     .via(ParquetIO.sink(SCHEMA)
 *       .withCompressionCodec(CompressionCodecName.SNAPPY))
 *     .to("destination/path")
 *     .withSuffix(".parquet"));
 * }</pre>
 *
 * @see <a href="https://beam.apache.org/documentation/io/built-in/parquet/">Beam ParquetIO
 *     documentation</a>
 */
@SuppressWarnings({
  "rawtypes", // TODO(https://github.com/apache/beam/issues/20447)
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class ParquetIO {
  private static final Logger LOG = LoggerFactory.getLogger(ParquetIO.class);

  /**
   * Reads {@link GenericRecord} from a Parquet file (or multiple Parquet files matching the
   * pattern).
   */
  public static Read read(Schema schema) {
    return new AutoValue_ParquetIO_Read.Builder()
        .setSchema(schema)
        .setInferBeamSchema(false)
        .build();
  }

  /**
   * Like {@link #read(Schema)}, but reads each file in a {@link PCollection} of {@link
   * ReadableFile}, which allows more flexible usage.
   */
  public static ReadFiles readFiles(Schema schema) {
    return new AutoValue_ParquetIO_ReadFiles.Builder()
        .setSchema(schema)
        .setInferBeamSchema(false)
        .build();
  }

  /**
   * Reads {@link GenericRecord} from a Parquet file (or multiple Parquet files matching the
   * pattern) and converts to user defined type using provided parseFn.
   */
  public static <T> Parse<T> parseGenericRecords(SerializableFunction<GenericRecord, T> parseFn) {
    return new AutoValue_ParquetIO_Parse.Builder<T>().setParseFn(parseFn).build();
  }

  /**
   * Reads {@link GenericRecord} from Parquet files and converts to user defined type using provided
   * {@code parseFn}.
   */
  public static <T> ParseFiles<T> parseFilesGenericRecords(
      SerializableFunction<GenericRecord, T> parseFn) {
    return new AutoValue_ParquetIO_ParseFiles.Builder<T>().setParseFn(parseFn).build();
  }

  /** Implementation of {@link #read(Schema)}. */
  @AutoValue
  public abstract static class Read extends PTransform<PBegin, PCollection<GenericRecord>> {

    abstract @Nullable ValueProvider<String> getFilepattern();

    abstract @Nullable Schema getSchema();

    abstract @Nullable Schema getProjectionSchema();

    abstract @Nullable Schema getEncoderSchema();

    abstract @Nullable GenericData getAvroDataModel();

    abstract @Nullable SerializableConfiguration getConfiguration();

    abstract boolean getInferBeamSchema();

    abstract Builder toBuilder();

    @AutoValue.Builder
    abstract static class Builder {

      abstract Builder setInferBeamSchema(boolean inferBeamSchema);

      abstract Builder setFilepattern(ValueProvider<String> filepattern);

      abstract Builder setSchema(Schema schema);

      abstract Builder setEncoderSchema(Schema schema);

      abstract Builder setProjectionSchema(Schema schema);

      abstract Builder setAvroDataModel(GenericData model);

      abstract Builder setConfiguration(SerializableConfiguration configuration);

      abstract Read build();
    }

    /** Reads from the given filename or filepattern. */
    public Read from(ValueProvider<String> filepattern) {
      return toBuilder().setFilepattern(filepattern).build();
    }

    /** Like {@link #from(ValueProvider)}. */
    public Read from(String filepattern) {
      return from(ValueProvider.StaticValueProvider.of(filepattern));
    }

    /**
     * Enable the reading with projection.
     *
     * @deprecated The {@code encoderSchema} parameter is redundant and this wrapper duplicates
     *     functionality already available upstream. Configure projection on a Hadoop {@link
     *     Configuration} using {@link AvroReadSupport#setRequestedProjection(Configuration, Schema)
     *     AvroReadSupport.setRequestedProjection} and {@link
     *     AvroReadSupport#setAvroReadSchema(Configuration, Schema)
     *     AvroReadSupport.setAvroReadSchema}, then pass it to {@link
     *     #withConfiguration(Configuration)}.
     */
    @Deprecated
    public Read withProjection(Schema projectionSchema, Schema encoderSchema) {
      return toBuilder()
          .setProjectionSchema(projectionSchema)
          .setEncoderSchema(encoderSchema)
          .build();
    }

    /** Specify Hadoop configuration for ParquetReader. */
    public Read withConfiguration(Map<String, String> configuration) {
      checkArgument(configuration != null, "configuration can not be null");
      return toBuilder().setConfiguration(SerializableConfiguration.fromMap(configuration)).build();
    }

    /** Specify Hadoop configuration for ParquetReader. */
    public Read withConfiguration(Configuration configuration) {
      checkArgument(configuration != null, "configuration can not be null");
      return toBuilder().setConfiguration(new SerializableConfiguration(configuration)).build();
    }

    public Read withBeamSchemas(boolean inferBeamSchema) {
      return toBuilder().setInferBeamSchema(inferBeamSchema).build();
    }

    /**
     * Define the Avro data model; see {@link AvroParquetReader.Builder#withDataModel(GenericData)}.
     */
    public Read withAvroDataModel(GenericData model) {
      return toBuilder().setAvroDataModel(model).build();
    }

    @Override
    public PCollection<GenericRecord> expand(PBegin input) {
      checkNotNull(getFilepattern(), "Filepattern cannot be null.");
      PCollection<ReadableFile> inputFiles =
          input
              .apply(
                  "Create filepattern", Create.ofProvider(getFilepattern(), StringUtf8Coder.of()))
              .apply(FileIO.matchAll())
              .apply(FileIO.readMatches());

      ReadFiles readFiles =
          readFiles(getSchema())
              .withBeamSchemas(getInferBeamSchema())
              .withAvroDataModel(getAvroDataModel())
              .withProjection(getProjectionSchema(), getEncoderSchema());
      if (getConfiguration() != null) {
        readFiles = readFiles.withConfiguration(getConfiguration().get());
      }

      return inputFiles.apply(readFiles);
    }

    @Override
    public void populateDisplayData(DisplayData.Builder builder) {
      super.populateDisplayData(builder);
      builder
          .addIfNotNull(
              DisplayData.item("filePattern", getFilepattern()).withLabel("Input File Pattern"))
          .addIfNotNull(DisplayData.item("schema", String.valueOf(getSchema())))
          .add(
              DisplayData.item("inferBeamSchema", getInferBeamSchema())
                  .withLabel("Infer Beam Schema"))
          .addIfNotNull(DisplayData.item("projectionSchema", String.valueOf(getProjectionSchema())))
          .addIfNotNull(DisplayData.item("avroDataModel", String.valueOf(getAvroDataModel())));
      if (this.getConfiguration() != null) {
        Configuration configuration = this.getConfiguration().get();
        for (Entry<String, String> entry : configuration) {
          if (entry.getKey().startsWith("parquet")) {
            builder.addIfNotNull(DisplayData.item(entry.getKey(), entry.getValue()));
          }
        }
      }
    }
  }

  /** Implementation of {@link #parseGenericRecords(SerializableFunction)}. */
  @AutoValue
  public abstract static class Parse<T> extends PTransform<PBegin, PCollection<T>> {
    abstract @Nullable ValueProvider<String> getFilepattern();

    abstract SerializableFunction<GenericRecord, T> getParseFn();

    abstract @Nullable Coder<T> getCoder();

    abstract @Nullable SerializableConfiguration getConfiguration();

    abstract Builder<T> toBuilder();

    @AutoValue.Builder
    abstract static class Builder<T> {
      abstract Builder<T> setFilepattern(ValueProvider<String> inputFiles);

      abstract Builder<T> setParseFn(SerializableFunction<GenericRecord, T> parseFn);

      abstract Builder<T> setCoder(Coder<T> coder);

      abstract Builder<T> setConfiguration(SerializableConfiguration configuration);

      abstract Parse<T> build();
    }

    public Parse<T> from(ValueProvider<String> filepattern) {
      return toBuilder().setFilepattern(filepattern).build();
    }

    public Parse<T> from(String filepattern) {
      return from(ValueProvider.StaticValueProvider.of(filepattern));
    }

    /** Specify the output coder to use for output of the {@code ParseFn}. */
    public Parse<T> withCoder(Coder<T> coder) {
      return (coder == null) ? this : toBuilder().setCoder(coder).build();
    }

    /** Specify Hadoop configuration for ParquetReader. */
    public Parse<T> withConfiguration(Map<String, String> configuration) {
      checkArgument(configuration != null, "configuration can not be null");
      return toBuilder().setConfiguration(SerializableConfiguration.fromMap(configuration)).build();
    }

    /** Specify Hadoop configuration for ParquetReader. */
    public Parse<T> withConfiguration(Configuration configuration) {
      checkArgument(configuration != null, "configuration can not be null");
      return toBuilder().setConfiguration(new SerializableConfiguration(configuration)).build();
    }

    @Override
    public PCollection<T> expand(PBegin input) {
      checkNotNull(getFilepattern(), "Filepattern cannot be null.");
      return input
          .apply("Create filepattern", Create.ofProvider(getFilepattern(), StringUtf8Coder.of()))
          .apply(FileIO.matchAll())
          .apply(FileIO.readMatches())
          .apply(
              parseFilesGenericRecords(getParseFn()).toBuilder()
                  .setCoder(getCoder())
                  .setConfiguration(getConfiguration())
                  .build());
    }

    @Override
    public void populateDisplayData(DisplayData.Builder builder) {
      super.populateDisplayData(builder);
      builder
          .addIfNotNull(
              DisplayData.item("filePattern", getFilepattern()).withLabel("Input File Pattern"))
          .add(DisplayData.item("parseFn", getParseFn().getClass()).withLabel("Parse function"));
      if (this.getCoder() != null) {
        builder.add(DisplayData.item("coder", getCoder().getClass()));
      }
      if (this.getConfiguration() != null) {
        Configuration configuration = this.getConfiguration().get();
        for (Entry<String, String> entry : configuration) {
          if (entry.getKey().startsWith("parquet")) {
            builder.addIfNotNull(DisplayData.item(entry.getKey(), entry.getValue()));
          }
        }
      }
    }
  }

  /** Implementation of {@link #parseFilesGenericRecords(SerializableFunction)}. */
  @AutoValue
  public abstract static class ParseFiles<T>
      extends PTransform<PCollection<ReadableFile>, PCollection<T>> {

    abstract SerializableFunction<GenericRecord, T> getParseFn();

    abstract @Nullable Coder<T> getCoder();

    abstract @Nullable SerializableConfiguration getConfiguration();

    abstract Builder<T> toBuilder();

    @AutoValue.Builder
    abstract static class Builder<T> {
      abstract Builder<T> setParseFn(SerializableFunction<GenericRecord, T> parseFn);

      abstract Builder<T> setCoder(Coder<T> coder);

      abstract Builder<T> setConfiguration(SerializableConfiguration configuration);

      abstract ParseFiles<T> build();
    }

    /** Specify the output coder to use for output of the {@code ParseFn}. */
    public ParseFiles<T> withCoder(Coder<T> coder) {
      return (coder == null) ? this : toBuilder().setCoder(coder).build();
    }

    /** Specify Hadoop configuration for ParquetReader. */
    public ParseFiles<T> withConfiguration(Map<String, String> configuration) {
      checkArgument(configuration != null, "configuration can not be null");
      return toBuilder().setConfiguration(SerializableConfiguration.fromMap(configuration)).build();
    }

    /** Specify Hadoop configuration for ParquetReader. */
    public ParseFiles<T> withConfiguration(Configuration configuration) {
      checkArgument(configuration != null, "configuration can not be null");
      return toBuilder().setConfiguration(new SerializableConfiguration(configuration)).build();
    }

    @Override
    public PCollection<T> expand(PCollection<ReadableFile> input) {
      checkArgument(!isGenericRecordOutput(), "Parse can't be used for reading as GenericRecord.");

      return input
          .apply(ParDo.of(new SplitReadFn<>(null, null, getParseFn(), getConfiguration())))
          .setCoder(inferCoder(input.getPipeline().getCoderRegistry()));
    }

    @Override
    public void populateDisplayData(DisplayData.Builder builder) {
      super.populateDisplayData(builder);
      builder.add(DisplayData.item("parseFn", getParseFn().getClass()).withLabel("Parse function"));
      if (this.getCoder() != null) {
        builder.add(DisplayData.item("coder", getCoder().getClass()));
      }
      if (this.getConfiguration() != null) {
        Configuration configuration = this.getConfiguration().get();
        for (Entry<String, String> entry : configuration) {
          if (entry.getKey().startsWith("parquet")) {
            builder.addIfNotNull(DisplayData.item(entry.getKey(), entry.getValue()));
          }
        }
      }
    }

    /** Returns true if expected output is {@code PCollection<GenericRecord>}. */
    private boolean isGenericRecordOutput() {
      String outputType = TypeDescriptors.outputOf(getParseFn()).getType().getTypeName();
      return outputType.equals(GenericRecord.class.getTypeName());
    }

    /**
     * Identifies the {@code Coder} to be used for the output PCollection.
     *
     * <p>throws an exception if expected output is of type {@link GenericRecord}.
     *
     * @param coderRegistry the {@link org.apache.beam.sdk.Pipeline}'s CoderRegistry to identify
     *     Coder for expected output type of {@link #getParseFn()}
     */
    private Coder<T> inferCoder(CoderRegistry coderRegistry) {
      if (isGenericRecordOutput()) {
        throw new IllegalArgumentException("Parse can't be used for reading as GenericRecord.");
      }

      // Use explicitly provided coder
      if (getCoder() != null) {
        return getCoder();
      }

      // If not GenericRecord infer it from ParseFn.
      try {
        return coderRegistry.getCoder(TypeDescriptors.outputOf(getParseFn()));
      } catch (CannotProvideCoderException e) {
        throw new IllegalArgumentException(
            "Unable to infer coder for output of parseFn. Specify it explicitly using .withCoder().",
            e);
      }
    }
  }

  /** Implementation of {@link #readFiles(Schema)}. */
  @AutoValue
  public abstract static class ReadFiles
      extends PTransform<PCollection<ReadableFile>, PCollection<GenericRecord>> {

    abstract @Nullable Schema getSchema();

    abstract @Nullable GenericData getAvroDataModel();

    abstract @Nullable Schema getEncoderSchema();

    abstract @Nullable Schema getProjectionSchema();

    abstract @Nullable SerializableConfiguration getConfiguration();

    abstract boolean getInferBeamSchema();

    abstract Builder toBuilder();

    @AutoValue.Builder
    abstract static class Builder {
      abstract Builder setSchema(Schema schema);

      abstract Builder setAvroDataModel(GenericData model);

      abstract Builder setEncoderSchema(Schema schema);

      abstract Builder setProjectionSchema(Schema schema);

      abstract Builder setConfiguration(SerializableConfiguration configuration);

      abstract Builder setInferBeamSchema(boolean inferBeamSchema);

      abstract ReadFiles build();
    }

    /**
     * Define the Avro data model; see {@link AvroParquetReader.Builder#withDataModel(GenericData)}.
     */
    public ReadFiles withAvroDataModel(GenericData model) {
      return toBuilder().setAvroDataModel(model).build();
    }

    /**
     * Enable the reading with projection.
     *
     * @deprecated The {@code encoderSchema} parameter is redundant and this wrapper duplicates
     *     functionality already available upstream. Configure projection on a Hadoop {@link
     *     Configuration} using {@link AvroReadSupport#setRequestedProjection(Configuration, Schema)
     *     AvroReadSupport.setRequestedProjection} and {@link
     *     AvroReadSupport#setAvroReadSchema(Configuration, Schema)
     *     AvroReadSupport.setAvroReadSchema}, then pass it to {@link
     *     #withConfiguration(Configuration)}.
     */
    @Deprecated
    public ReadFiles withProjection(Schema projectionSchema, Schema encoderSchema) {
      return toBuilder()
          .setProjectionSchema(projectionSchema)
          .setEncoderSchema(encoderSchema)
          .build();
    }

    /** Specify Hadoop configuration for ParquetReader. */
    public ReadFiles withConfiguration(Map<String, String> configuration) {
      checkArgument(configuration != null, "configuration can not be null");
      return toBuilder().setConfiguration(SerializableConfiguration.fromMap(configuration)).build();
    }

    /** Specify Hadoop configuration for ParquetReader. */
    public ReadFiles withConfiguration(Configuration configuration) {
      checkArgument(configuration != null, "configuration can not be null");
      return toBuilder().setConfiguration(new SerializableConfiguration(configuration)).build();
    }

    public ReadFiles withBeamSchemas(boolean inferBeamSchema) {
      return toBuilder().setInferBeamSchema(inferBeamSchema).build();
    }

    @Override
    public PCollection<GenericRecord> expand(PCollection<ReadableFile> input) {
      checkNotNull(getSchema(), "Schema can not be null");
      return input
          .apply(
              ParDo.of(
                  new SplitReadFn<>(
                      getAvroDataModel(),
                      getProjectionSchema(),
                      GenericRecordPassthroughFn.create(),
                      getConfiguration())))
          .setCoder(getCollectionCoder());
    }

    @Override
    public void populateDisplayData(DisplayData.Builder builder) {
      super.populateDisplayData(builder);
      builder
          .addIfNotNull(DisplayData.item("schema", String.valueOf(getSchema())))
          .add(
              DisplayData.item("inferBeamSchema", getInferBeamSchema())
                  .withLabel("Infer Beam Schema"))
          .addIfNotNull(DisplayData.item("projectionSchema", String.valueOf(getProjectionSchema())))
          .addIfNotNull(DisplayData.item("avroDataModel", String.valueOf(getAvroDataModel())));
      if (this.getConfiguration() != null) {
        Configuration configuration = this.getConfiguration().get();
        for (Entry<String, String> entry : configuration) {
          if (entry.getKey().startsWith("parquet")) {
            builder.addIfNotNull(DisplayData.item(entry.getKey(), entry.getValue()));
          }
        }
      }
    }

    /**
     * Returns {@link org.apache.beam.sdk.schemas.SchemaCoder} when using Beam schemas, {@link
     * AvroCoder} when not using Beam schema.
     */
    private Coder<GenericRecord> getCollectionCoder() {
      Schema coderSchema = getProjectionSchema() != null ? getEncoderSchema() : getSchema();

      return getInferBeamSchema() ? AvroUtils.schemaCoder(coderSchema) : AvroCoder.of(coderSchema);
    }

    @DoFn.BoundedPerElement
    static final class SplitReadFn<T> extends DoFn<ReadableFile, T> {
      private final Class<? extends GenericData> modelClass;
      private final String requestSchemaString;
      // Default initial splitting the file into blocks of 64MB. Unit of SPLIT_LIMIT is byte.
      private static final long SPLIT_LIMIT = 64000000;
      // Cap for buffering an entire unprojected, unfiltered Parquet file in one sequential GET
      // (eliminating the separate footer HTTP Range GET and enabling parallel striped GCS reads).
      private static final int WHOLE_FILE_BUFFER_MAX_BYTES = 32 * 1024 * 1024;
      private static final int WHOLE_FILE_BUFFER_POOL_MIN_BYTES = 4 * 1024 * 1024;
      // Minimum contiguous projected row-group span to coalesce into a single cold read
      // (matches GcsUtilV2.PARALLEL_READ_MIN_BYTES so GCS stripes it across parallel Range GETs).
      private static final int ROW_GROUP_PREFETCH_MIN_BYTES = 16 * 1024 * 1024;
      private static final long WHOLE_FILE_BUFFER_MIN_HEAP_BYTES = 1024L * 1024 * 1024;
      private static final int WHOLE_FILE_BUFFER_MAX_PERMITS =
          Math.max(
              2, Math.min(8, (int) (Runtime.getRuntime().maxMemory() / (512L * 1024 * 1024))));
      private static final java.util.concurrent.Semaphore WHOLE_FILE_BUFFER_PERMITS =
          new java.util.concurrent.Semaphore(WHOLE_FILE_BUFFER_MAX_PERMITS);
      private static final java.util.ArrayDeque<java.lang.ref.SoftReference<byte[]>>
          WHOLE_FILE_BUFFER_POOL = new java.util.ArrayDeque<>(WHOLE_FILE_BUFFER_MAX_PERMITS);

      @VisibleForTesting
      static boolean shouldBufferWholeFile(
          @Nullable String requestSchemaString,
          ParquetReadOptions options,
          boolean fullFileRestriction,
          long fileSize) {
        // Note: ParquetReadOptions.useRecordFilter() defaults to true even when no filter
        // predicate is configured (getRecordFilter() == FilterCompat.NOOP), so check
        // FilterCompat.isFilteringRequired rather than !options.useRecordFilter().
        return requestSchemaString == null
            && !FilterCompat.isFilteringRequired(options.getRecordFilter())
            && fullFileRestriction
            && fileSize > 0
            && fileSize <= WHOLE_FILE_BUFFER_MAX_BYTES;
      }

      /**
       * Returns {@code {minStart, span}} when the requested column chunks of {@code block} form a
       * dense ({@code >= 75%}) contiguous span in {@code [16 MiB, 32 MiB]}, or {@code null}
       * otherwise. Coalescing such spans turns multiple sequential reads into one cold read that
       * {@code GcsSeekableByteChannel} can stripe in parallel without reading trailing unprojected
       * columns or over-reading sparse projections.
       */
      @VisibleForTesting
      static @Nullable long[] computeDenseRowGroupSpan(
          org.apache.parquet.hadoop.metadata.BlockMetaData block,
          java.util.Set<org.apache.parquet.hadoop.metadata.ColumnPath> requestedPaths) {
        long minStart = Long.MAX_VALUE;
        long maxEnd = -1L;
        long sumBytes = 0L;
        for (org.apache.parquet.hadoop.metadata.ColumnChunkMetaData col : block.getColumns()) {
          if (!requestedPaths.contains(col.getPath())) {
            continue;
          }
          long start = col.getStartingPos();
          long size = col.getTotalSize();
          if (start < 0 || size <= 0) {
            continue;
          }
          long end = start + size;
          if (start < minStart) {
            minStart = start;
          }
          if (end > maxEnd) {
            maxEnd = end;
          }
          sumBytes += size;
        }
        if (maxEnd <= minStart) {
          return null;
        }
        long span = maxEnd - minStart;
        if (span < ROW_GROUP_PREFETCH_MIN_BYTES || span > WHOLE_FILE_BUFFER_MAX_BYTES) {
          return null;
        }
        if (sumBytes * 4 < span * 3) {
          return null;
        }
        return new long[] {minStart, span};
      }

      private static byte[] acquireWholeFileBuffer(int fileLen) {
        if (fileLen < WHOLE_FILE_BUFFER_POOL_MIN_BYTES) {
          return new byte[fileLen];
        }
        synchronized (WHOLE_FILE_BUFFER_POOL) {
          while (!WHOLE_FILE_BUFFER_POOL.isEmpty()) {
            byte[] buf = WHOLE_FILE_BUFFER_POOL.pollFirst().get();
            if (buf != null && buf.length >= fileLen) {
              return buf;
            }
          }
        }
        return new byte[WHOLE_FILE_BUFFER_MAX_BYTES];
      }

      private static void releaseWholeFileBuffer(@Nullable byte[] buf) {
        if (buf == null || buf.length != WHOLE_FILE_BUFFER_MAX_BYTES) {
          return;
        }
        synchronized (WHOLE_FILE_BUFFER_POOL) {
          if (WHOLE_FILE_BUFFER_POOL.size() < WHOLE_FILE_BUFFER_MAX_PERMITS) {
            WHOLE_FILE_BUFFER_POOL.addFirst(new java.lang.ref.SoftReference<>(buf));
          }
        }
      }

      private static final Cache<FooterCacheKey, ParquetFooterSummary> FOOTER_CACHE =
          CacheBuilder.newBuilder().maximumSize(4096).softValues().build();

      private @Nullable final SerializableConfiguration configuration;

      private final SerializableFunction<GenericRecord, T> parseFn;

      private transient @Nullable AvroReadSupport<GenericRecord> cachedReadSupport;
      private transient @Nullable AvroReadSupport<GenericRecord> cachedGenericReadSupport;
      private transient boolean canUseGenericDefault;
      private transient @Nullable String lastCheckedAvroSchema;
      private transient boolean lastCheckedAvroSchemaIsGeneric;
      private transient @Nullable ParquetReadOptions cachedOptions;
      private transient @Nullable ParquetReadOptions cachedMetadataOptions;

      private static final class FooterCacheKey {
        private final String resourceId;
        private final long sizeBytes;
        private final long lastModifiedMillis;

        FooterCacheKey(String resourceId, long sizeBytes, long lastModifiedMillis) {
          this.resourceId = resourceId;
          this.sizeBytes = sizeBytes;
          this.lastModifiedMillis = lastModifiedMillis;
        }

        @Override
        public boolean equals(@Nullable Object o) {
          if (this == o) {
            return true;
          }
          if (!(o instanceof FooterCacheKey)) {
            return false;
          }
          FooterCacheKey that = (FooterCacheKey) o;
          return sizeBytes == that.sizeBytes
              && lastModifiedMillis == that.lastModifiedMillis
              && resourceId.equals(that.resourceId);
        }

        @Override
        public int hashCode() {
          return Objects.hash(resourceId, sizeBytes, lastModifiedMillis);
        }
      }

      private static final class ParquetFooterSummary {
        final long[] blockByteSizes;
        final long[] blockRowCounts;
        // Exact trailing (footerLen + 8) bytes of the file so subsequent opens on the same worker
        // skip the footer HTTP Range GET (typically 2-8 KiB vs 64 KiB tail fetch).
        final @Nullable byte[] footerTail;
        final long footerTailStart;

        ParquetFooterSummary(
            List<BlockMetaData> rowGroups, @Nullable byte[] footerTail, long footerTailStart) {
          int n = rowGroups.size();
          this.blockByteSizes = new long[n];
          this.blockRowCounts = new long[n];
          for (int i = 0; i < n; i++) {
            BlockMetaData block = rowGroups.get(i);
            this.blockByteSizes[i] = block.getTotalByteSize();
            this.blockRowCounts[i] = block.getRowCount();
          }
          this.footerTail = footerTail;
          this.footerTailStart = footerTailStart;
        }
      }

      SplitReadFn(
          GenericData model,
          Schema requestSchema,
          SerializableFunction<GenericRecord, T> parseFn,
          @Nullable SerializableConfiguration configuration) {

        this.modelClass = model != null ? model.getClass() : null;
        this.requestSchemaString = requestSchema != null ? requestSchema.toString() : null;
        this.parseFn = checkNotNull(parseFn, "GenericRecord parse function can't be null");
        this.configuration = configuration;
      }

      @Setup
      public void setup() throws Exception {
        ensureInitialized();
      }

      private void ensureInitialized() throws ReflectiveOperationException {
        if (cachedOptions != null) {
          return;
        }
        GenericData model = buildModelObject(modelClass);
        Configuration baseConf = SerializableConfiguration.newConfiguration(configuration);
        if (model != null
            && (model.getClass() == GenericData.class || model.getClass() == SpecificData.class)) {
          baseConf.setBoolean(AvroReadSupport.AVRO_COMPATIBILITY, true);
        } else {
          baseConf.setBoolean(AvroReadSupport.AVRO_COMPATIBILITY, false);
        }
        ParquetReadOptions metadataOptions = HadoopReadOptions.builder(baseConf).build();
        Configuration readConf = new Configuration(baseConf);
        Schema parsedRequestSchema = null;
        if (requestSchemaString != null) {
          parsedRequestSchema = new Schema.Parser().parse(requestSchemaString);
          AvroReadSupport.setRequestedProjection(readConf, parsedRequestSchema);
        }
        boolean defaultModel =
            model == null && baseConf.get(AvroReadSupport.AVRO_DATA_SUPPLIER) == null;
        if (defaultModel
            && parsedRequestSchema != null
            && !hasSpecificClass(
                parsedRequestSchema,
                java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>()))) {
          // Avoid AvroReadSupport's SpecificDataSupplier fallback when no generated SpecificRecord
          // class exists for the requested schema (keeps AVRO_COMPATIBILITY=false above).
          this.cachedReadSupport = new AvroReadSupport<>(GenericData.get());
          this.canUseGenericDefault = false;
        } else {
          this.cachedReadSupport = new AvroReadSupport<>(model);
          this.canUseGenericDefault = defaultModel && parsedRequestSchema == null;
          if (this.canUseGenericDefault) {
            this.cachedGenericReadSupport = new AvroReadSupport<>(GenericData.get());
          }
        }
        this.cachedMetadataOptions = metadataOptions;
        this.cachedOptions = HadoopReadOptions.builder(readConf).build();
      }

      private static boolean hasSpecificClass(Schema schema, java.util.Set<Schema> seen) {
        if (schema == null || !seen.add(schema)) {
          return false;
        }
        switch (schema.getType()) {
          case RECORD:
            if (SpecificData.get().getClass(schema) != null) {
              return true;
            }
            for (Schema.Field field : schema.getFields()) {
              if (hasSpecificClass(field.schema(), seen)) {
                return true;
              }
            }
            return false;
          case ENUM:
          case FIXED:
            return SpecificData.get().getClass(schema) != null;
          case ARRAY:
            return hasSpecificClass(schema.getElementType(), seen);
          case MAP:
            return hasSpecificClass(schema.getValueType(), seen);
          case UNION:
            for (Schema branch : schema.getTypes()) {
              if (hasSpecificClass(branch, seen)) {
                return true;
              }
            }
            return false;
          default:
            return false;
        }
      }

      private static FooterCacheKey footerCacheKey(ReadableFile file) {
        return new FooterCacheKey(
            file.getMetadata().resourceId().toString(),
            file.getMetadata().sizeBytes(),
            file.getMetadata().lastModifiedMillis());
      }

      private ParquetFooterSummary getFooterSummary(ReadableFile file) throws Exception {
        FooterCacheKey key = footerCacheKey(file);
        ParquetFooterSummary cached = FOOTER_CACHE.getIfPresent(key);
        if (cached != null) {
          return cached;
        }
        ensureInitialized();
        SeekableByteChannel channel = file.openSeekable();
        BeamParquetInputFile inputFile = new BeamParquetInputFile(channel);
        try (ParquetFileReader reader = ParquetFileReader.open(inputFile, cachedMetadataOptions)) {
          byte[] tail = inputFile.extractFooterTail();
          long tailStart = tail != null ? inputFile.getLength() - tail.length : -1L;
          ParquetFooterSummary summary =
              new ParquetFooterSummary(reader.getRowGroups(), tail, tailStart);
          FOOTER_CACHE.put(key, summary);
          return summary;
        } catch (Throwable t) {
          try {
            channel.close();
          } catch (IOException suppressed) {
            t.addSuppressed(suppressed);
          }
          throw t;
        }
      }

      private ParquetFileReader openReaderWithCachedFooter(
          ReadableFile file,
          ParquetReadOptions options,
          OffsetRange restriction,
          boolean[] acquiredWholeFilePermit,
          byte[][] borrowedWholeFileBuf,
          BeamParquetInputFile[] inputFileOut)
          throws IOException {
        FooterCacheKey key = footerCacheKey(file);
        ParquetFooterSummary cached = FOOTER_CACHE.getIfPresent(key);
        SeekableByteChannel channel = file.openSeekable();
        boolean permitHeld = false;
        byte[] pooledBuf = null;
        try {
          BeamParquetInputFile inputFile;
          long fileSize = file.getMetadata().sizeBytes();
          boolean fullFileRestriction =
              restriction.getFrom() == 0
                  && (cached == null || restriction.getTo() >= cached.blockByteSizes.length);
          if (shouldBufferWholeFile(requestSchemaString, options, fullFileRestriction, fileSize)
              && Runtime.getRuntime().maxMemory() >= WHOLE_FILE_BUFFER_MIN_HEAP_BYTES
              && WHOLE_FILE_BUFFER_PERMITS.tryAcquire()) {
            permitHeld = true;
            int fileLen = (int) fileSize;
            byte[] fullBytes = acquireWholeFileBuffer(fileLen);
            pooledBuf = fullBytes;
            ByteBuffer bb = ByteBuffer.wrap(fullBytes, 0, fileLen);
            while (bb.hasRemaining()) {
              int n = channel.read(bb);
              if (n < 0) {
                break;
              }
            }
            if (bb.position() == fileLen) {
              inputFile = new BeamParquetInputFile(channel, fullBytes, 0L, fileLen);
            } else {
              releaseWholeFileBuffer(fullBytes);
              pooledBuf = null;
              WHOLE_FILE_BUFFER_PERMITS.release();
              permitHeld = false;
              channel.position(0L);
              inputFile =
                  (cached != null && cached.footerTail != null)
                      ? new BeamParquetInputFile(
                          channel, cached.footerTail, cached.footerTailStart)
                      : new BeamParquetInputFile(channel);
            }
          } else if (cached != null && cached.footerTail != null) {
            inputFile = new BeamParquetInputFile(channel, cached.footerTail, cached.footerTailStart);
          } else {
            inputFile = new BeamParquetInputFile(channel);
          }
          ParquetFileReader reader = ParquetFileReader.open(inputFile, options);
          if (cached == null || cached.footerTail == null) {
            byte[] tail = inputFile.extractFooterTail();
            if (tail != null) {
              long tailStart = inputFile.getLength() - tail.length;
              FOOTER_CACHE.put(
                  key, new ParquetFooterSummary(reader.getRowGroups(), tail, tailStart));
            }
          }
          acquiredWholeFilePermit[0] = permitHeld;
          borrowedWholeFileBuf[0] = pooledBuf;
          inputFileOut[0] = inputFile;
          return reader;
        } catch (Throwable t) {
          if (pooledBuf != null) {
            releaseWholeFileBuffer(pooledBuf);
          }
          if (permitHeld) {
            WHOLE_FILE_BUFFER_PERMITS.release();
          }
          try {
            channel.close();
          } catch (IOException suppressed) {
            t.addSuppressed(suppressed);
          }
          throw t;
        }
      }

      @ProcessElement
      public void processElement(
          @Element ReadableFile file,
          RestrictionTracker<OffsetRange, Long> tracker,
          OutputReceiver<T> outputReceiver)
          throws Exception {
        LOG.debug(
            "start {} to {}",
            tracker.currentRestriction().getFrom(),
            tracker.currentRestriction().getTo());
        ensureInitialized();
        AvroReadSupport<GenericRecord> readSupport = cachedReadSupport;
        ParquetReadOptions options = cachedOptions;
        boolean[] acquiredWholeFilePermit = new boolean[1];
        byte[][] borrowedWholeFileBuf = new byte[1][];
        BeamParquetInputFile[] inputFileOut = new BeamParquetInputFile[1];
        try (ParquetFileReader reader =
            openReaderWithCachedFooter(
                file,
                options,
                tracker.currentRestriction(),
                acquiredWholeFilePermit,
                borrowedWholeFileBuf,
                inputFileOut)) {
          Filter filter = checkNotNull(options.getRecordFilter(), "filter");
          Configuration hadoopConf = ((HadoopReadOptions) options).getConf();
          FileMetaData parquetFileMetadata = reader.getFooter().getFileMetaData();
          MessageType fileSchema = parquetFileMetadata.getSchema();
          Map<String, String> fileMetadata = parquetFileMetadata.getKeyValueMetaData();
          if (canUseGenericDefault && cachedGenericReadSupport != null) {
            String avroSchemaStr = fileMetadata.get("parquet.avro.schema");
            if (avroSchemaStr != null) {
              boolean isGeneric;
              if (avroSchemaStr.equals(lastCheckedAvroSchema)) {
                isGeneric = lastCheckedAvroSchemaIsGeneric;
              } else {
                try {
                  Schema parsed = new Schema.Parser().parse(avroSchemaStr);
                  isGeneric =
                      !hasSpecificClass(
                          parsed,
                          java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>()));
                } catch (RuntimeException e) {
                  isGeneric = false;
                }
                lastCheckedAvroSchema = avroSchemaStr;
                lastCheckedAvroSchemaIsGeneric = isGeneric;
              }
              if (isGeneric) {
                readSupport = cachedGenericReadSupport;
              }
            }
          }
          ReadSupport.ReadContext readContext =
              readSupport.init(
                  new InitContext(
                      hadoopConf,
                      Maps.transformValues(fileMetadata, ImmutableSet::of),
                      fileSchema));
          ColumnIOFactory columnIOFactory = new ColumnIOFactory(parquetFileMetadata.getCreatedBy());

          RecordMaterializer<GenericRecord> recordConverter =
              readSupport.prepareForRead(hadoopConf, fileMetadata, fileSchema, readContext);
          reader.setRequestedSchema(readContext.getRequestedSchema());
          MessageColumnIO columnIO =
              columnIOFactory.getColumnIO(readContext.getRequestedSchema(), fileSchema, true);
          long currentBlock = tracker.currentRestriction().getFrom();
          for (int i = 0; i < currentBlock; i++) {
            reader.skipNextRowGroup();
          }
          Filter activeFilter = options.useRecordFilter() ? filter : FilterCompat.NOOP;
          boolean hasRecordFilter = FilterCompat.isFilteringRequired(activeFilter);
          java.util.List<org.apache.parquet.hadoop.metadata.BlockMetaData> rowGroups =
              reader.getRowGroups();
          java.util.Set<org.apache.parquet.hadoop.metadata.ColumnPath> requestedPaths = null;
          if (!acquiredWholeFilePermit[0] && !FilterCompat.isFilteringRequired(filter)) {
            requestedPaths = new java.util.HashSet<>();
            for (String[] path : readContext.getRequestedSchema().getPaths()) {
              requestedPaths.add(org.apache.parquet.hadoop.metadata.ColumnPath.get(path));
            }
          }
          while (tracker.tryClaim(currentBlock)) {
            byte[] rgBuf = null;
            boolean rgPermit = false;
            PageReadStore pages;
            try {
              if (requestedPaths != null
                  && inputFileOut[0] != null
                  && currentBlock < rowGroups.size()
                  && Runtime.getRuntime().maxMemory() >= WHOLE_FILE_BUFFER_MIN_HEAP_BYTES) {
                long[] span =
                    computeDenseRowGroupSpan(rowGroups.get((int) currentBlock), requestedPaths);
                if (span != null && WHOLE_FILE_BUFFER_PERMITS.tryAcquire()) {
                  rgPermit = true;
                  int spanLen = (int) span[1];
                  rgBuf = acquireWholeFileBuffer(spanLen);
                  if (!inputFileOut[0].prefetchRange(span[0], spanLen, rgBuf)) {
                    releaseWholeFileBuffer(rgBuf);
                    rgBuf = null;
                    WHOLE_FILE_BUFFER_PERMITS.release();
                    rgPermit = false;
                  }
                }
              }
              pages = reader.readNextRowGroup();
            } finally {
              if (rgBuf != null) {
                inputFileOut[0].clearPrefetchRange(rgBuf);
                releaseWholeFileBuffer(rgBuf);
              }
              if (rgPermit) {
                WHOLE_FILE_BUFFER_PERMITS.release();
              }
            }
            LOG.debug("block {} read in memory. row count = {}", currentBlock, pages.getRowCount());
            currentBlock += 1;
            RecordReader<GenericRecord> recordReader =
                columnIO.getRecordReader(pages, recordConverter, activeFilter);
            long currentRow = 0;
            long totalRows = pages.getRowCount();
            while (currentRow < totalRows) {
              try {
                GenericRecord record;
                currentRow += 1;
                try {
                  record = recordReader.read();
                } catch (RecordMaterializer.RecordMaterializationException e) {
                  LOG.warn(
                      "skipping a corrupt record at {} in block {} in file {}",
                      currentRow,
                      currentBlock,
                      file.toString());
                  continue;
                }
                if (record == null) {
                  // it happens when a record is filtered out in this block
                  LOG.debug(
                      "record is filtered out by reader in block {} in file {}",
                      currentBlock,
                      file.toString());
                  continue;
                }
                if (hasRecordFilter && recordReader.shouldSkipCurrentRecord()) {
                  // this record is being filtered via the filter2 package
                  LOG.debug(
                      "skipping record at {} in block {} in file {}",
                      currentRow,
                      currentBlock,
                      file.toString());
                  continue;
                }
                outputReceiver.output(parseFn.apply(record));
              } catch (RuntimeException e) {

                throw new ParquetDecodingException(
                    format(
                        "Can not read value at %d in block %d in file %s",
                        currentRow, currentBlock, file.toString()),
                    e);
              }
            }
            LOG.debug(
                "Finish processing {} rows from block {} in file {}",
                currentRow,
                currentBlock - 1,
                file.toString());
          }
        } finally {
          if (borrowedWholeFileBuf[0] != null) {
            releaseWholeFileBuffer(borrowedWholeFileBuf[0]);
            borrowedWholeFileBuf[0] = null;
          }
          if (acquiredWholeFilePermit[0]) {
            WHOLE_FILE_BUFFER_PERMITS.release();
          }
        }
      }

      public Configuration getConfWithModelClass() throws ReflectiveOperationException {
        Configuration conf = SerializableConfiguration.newConfiguration(configuration);
        GenericData model = buildModelObject(modelClass);

        if (model != null
            && (model.getClass() == GenericData.class || model.getClass() == SpecificData.class)) {
          conf.setBoolean(AvroReadSupport.AVRO_COMPATIBILITY, true);
        } else {
          conf.setBoolean(AvroReadSupport.AVRO_COMPATIBILITY, false);
        }
        return conf;
      }

      @GetInitialRestriction
      public OffsetRange getInitialRestriction(@Element ReadableFile file) throws Exception {
        return new OffsetRange(0, getFooterSummary(file).blockByteSizes.length);
      }

      @SplitRestriction
      public void split(
          @Restriction OffsetRange restriction,
          OutputReceiver<OffsetRange> out,
          @Element ReadableFile file)
          throws Exception {
        ParquetFooterSummary summary = getFooterSummary(file);
        for (OffsetRange offsetRange :
            splitBlockSizesWithLimit(
                restriction.getFrom(), restriction.getTo(), summary.blockByteSizes, SPLIT_LIMIT)) {
          out.output(offsetRange);
        }
      }

      private ArrayList<OffsetRange> splitBlockSizesWithLimit(
          long start, long end, long[] blockByteSizes, long limit) {
        ArrayList<OffsetRange> offsetList = new ArrayList<>();
        long totalSize = 0;
        long rangeStart = start;
        for (long rangeEnd = start; rangeEnd < end; rangeEnd++) {
          totalSize += blockByteSizes[(int) rangeEnd];
          if (totalSize >= limit) {
            offsetList.add(new OffsetRange(rangeStart, rangeEnd + 1));
            rangeStart = rangeEnd + 1;
            totalSize = 0;
          }
        }
        if (totalSize != 0) {
          offsetList.add(new OffsetRange(rangeStart, end));
        }
        return offsetList;
      }

      public ArrayList<OffsetRange> splitBlockWithLimit(
          long start, long end, List<BlockMetaData> blockList, long limit) {
        ArrayList<OffsetRange> offsetList = new ArrayList<>();
        long totalSize = 0;
        long rangeStart = start;
        for (long rangeEnd = start; rangeEnd < end; rangeEnd++) {
          totalSize += blockList.get((int) rangeEnd).getTotalByteSize();
          if (totalSize >= limit) {
            offsetList.add(new OffsetRange(rangeStart, rangeEnd + 1));
            rangeStart = rangeEnd + 1;
            totalSize = 0;
          }
        }
        if (totalSize != 0) {
          offsetList.add(new OffsetRange(rangeStart, end));
        }
        return offsetList;
      }

      @NewTracker
      public RestrictionTracker<OffsetRange, Long> newTracker(
          @Restriction OffsetRange restriction, @Element ReadableFile file) throws Exception {
        return new BlockTracker(restriction, 0L, 0L);
      }

      @GetRestrictionCoder
      public OffsetRange.Coder getRestrictionCoder() {
        return new OffsetRange.Coder();
      }

      @GetSize
      public double getSize(@Element ReadableFile file, @Restriction OffsetRange restriction)
          throws Exception {
        return getRecordCountAndSize(file, restriction).getSize();
      }

      private CountAndSize getRecordCountAndSize(ReadableFile file, OffsetRange restriction)
          throws Exception {
        ParquetFooterSummary summary = getFooterSummary(file);
        double size = 0;
        double recordCount = 0;
        for (long i = restriction.getFrom(); i < restriction.getTo(); i++) {
          int idx = (int) i;
          recordCount += summary.blockRowCounts[idx];
          size += summary.blockByteSizes[idx];
        }
        return CountAndSize.create(recordCount, size);
      }

      @AutoValue
      abstract static class CountAndSize {
        static CountAndSize create(double count, double size) {
          return new AutoValue_ParquetIO_ReadFiles_SplitReadFn_CountAndSize(count, size);
        }

        abstract double getCount();

        abstract double getSize();
      }
    }

    public static class BlockTracker extends OffsetRangeTracker {
      private long totalWork;
      private long progress;
      private long approximateRecordSize;

      public BlockTracker(OffsetRange range, long totalByteSize, long recordCount) {
        super(range);
        if (recordCount != 0) {
          this.approximateRecordSize = totalByteSize / recordCount;
          // Ensure that totalWork = approximateRecordSize * recordCount
          this.totalWork = approximateRecordSize * recordCount;
          this.progress = 0;
        }
      }

      public void makeProgress() throws IOException {
        progress += approximateRecordSize;
        if (progress > totalWork) {
          throw new IOException("Making progress out of range");
        }
      }

      @Override
      // TODO(BEAM-10842): Refine the BlockTracker to provide better progress.
      public Progress getProgress() {
        return super.getProgress();
      }
    }

    public static class BeamParquetInputFile implements InputFile {
      private static final int TAIL_CACHE_BYTES = 64 * 1024;
      private final SeekableByteChannel seekableByteChannel;
      private final @Nullable byte[] initialTailBuffer;
      private final long initialTailStart;
      private final int initialTailLength;
      private long cachedLength = -1L;
      private @Nullable DirectChannelSeekableInputStream lastStream;

      public BeamParquetInputFile(SeekableByteChannel seekableByteChannel) {
        this(seekableByteChannel, null, -1L, 0);
      }

      BeamParquetInputFile(
          SeekableByteChannel seekableByteChannel,
          @Nullable byte[] initialTailBuffer,
          long initialTailStart) {
        this(
            seekableByteChannel,
            initialTailBuffer,
            initialTailStart,
            initialTailBuffer != null ? initialTailBuffer.length : 0);
      }

      BeamParquetInputFile(
          SeekableByteChannel seekableByteChannel,
          @Nullable byte[] initialTailBuffer,
          long initialTailStart,
          int initialTailLength) {
        this.seekableByteChannel = seekableByteChannel;
        this.initialTailBuffer = initialTailBuffer;
        this.initialTailStart = initialTailStart;
        this.initialTailLength = initialTailLength;
      }

      /**
       * Returns a trimmed copy of the trailing {@code footerLen + 8} bytes if the footer fit inside
       * the 64 KiB tail read, or {@code null} otherwise.
       */
      @Nullable
      byte[] extractFooterTail() {
        DirectChannelSeekableInputStream s = this.lastStream;
        if (s == null || s.tailBuffer == null || s.tailLength < 8 || cachedLength < 0) {
          return null;
        }
        if (s.tailStart + s.tailLength != cachedLength) {
          return null;
        }
        byte[] buf = s.tailBuffer;
        int off = s.tailLength - 8;
        int footerLen =
            (buf[off] & 0xFF)
                | ((buf[off + 1] & 0xFF) << 8)
                | ((buf[off + 2] & 0xFF) << 16)
                | ((buf[off + 3] & 0xFF) << 24);
        int totalTail = footerLen + 8;
        if (footerLen <= 0 || totalTail > s.tailLength || totalTail < 8) {
          return null;
        }
        return java.util.Arrays.copyOfRange(buf, s.tailLength - totalTail, s.tailLength);
      }

      boolean prefetchRange(long start, int len, byte[] buf) throws IOException {
        DirectChannelSeekableInputStream s = this.lastStream;
        if (s == null) {
          return false;
        }
        return s.prefetchRange(start, len, buf);
      }

      void clearPrefetchRange(byte[] expectedBuf) {
        DirectChannelSeekableInputStream s = this.lastStream;
        if (s != null) {
          s.clearPrefetchRange(expectedBuf);
        }
      }

      @Override
      public long getLength() throws IOException {
        if (cachedLength < 0) {
          cachedLength = seekableByteChannel.size();
        }
        return cachedLength;
      }

      @Override
      public SeekableInputStream newStream() {
        DirectChannelSeekableInputStream s =
            new DirectChannelSeekableInputStream(
                seekableByteChannel, initialTailBuffer, initialTailStart, initialTailLength);
        this.lastStream = s;
        return s;
      }

      private final class DirectChannelSeekableInputStream extends SeekableInputStream {
        private final SeekableByteChannel channel;
        private long pos;
        private long channelPos;
        private @Nullable byte[] tailBuffer;
        private long tailStart = -1L;
        private int tailLength = 0;
        private final byte[] singleByte = new byte[1];

        DirectChannelSeekableInputStream(
            SeekableByteChannel channel,
            @Nullable byte[] initialTailBuffer,
            long initialTailStart,
            int initialTailLength) {
          this.channel = channel;
          if (initialTailBuffer != null && initialTailStart >= 0) {
            this.tailBuffer = initialTailBuffer;
            this.tailStart = initialTailStart;
            this.tailLength = initialTailLength;
          }
          try {
            this.channelPos = channel.position();
            this.pos =
                (initialTailBuffer != null && initialTailStart == 0L) ? 0L : this.channelPos;
          } catch (IOException e) {
            this.pos = 0L;
            this.channelPos = 0L;
          }
        }

        private void ensureTailLoaded(long fileLen) throws IOException {
          if (tailBuffer != null || fileLen <= 0) {
            return;
          }
          int toRead = (int) Math.min(fileLen, TAIL_CACHE_BYTES);
          long start = fileLen - toRead;
          byte[] buf = new byte[toRead];
          channel.position(start);
          ByteBuffer bb = ByteBuffer.wrap(buf);
          while (bb.hasRemaining()) {
            int n = channel.read(bb);
            if (n < 0) {
              break;
            }
          }
          this.tailBuffer = buf;
          this.tailStart = start;
          this.tailLength = bb.position();
          this.channelPos = start + this.tailLength;
        }

        private boolean canServeFromTail(long readPos) throws IOException {
          if (tailBuffer != null) {
            return readPos >= tailStart && readPos < tailStart + tailLength;
          }
          long len = getLength();
          if (len > 0 && readPos >= Math.max(0L, len - TAIL_CACHE_BYTES) && readPos < len) {
            ensureTailLoaded(len);
            return tailBuffer != null && readPos >= tailStart && readPos < tailStart + tailLength;
          }
          return false;
        }

        boolean prefetchRange(long start, int len, byte[] buf) throws IOException {
          if (channelPos != start) {
            channel.position(start);
            channelPos = start;
          }
          ByteBuffer bb = ByteBuffer.wrap(buf, 0, len);
          while (bb.hasRemaining()) {
            int n = channel.read(bb);
            if (n < 0) {
              break;
            }
          }
          channelPos = start + bb.position();
          if (bb.position() == len) {
            this.tailBuffer = buf;
            this.tailStart = start;
            this.tailLength = len;
            return true;
          }
          return false;
        }

        void clearPrefetchRange(byte[] expectedBuf) {
          if (this.tailBuffer == expectedBuf) {
            this.tailBuffer = null;
            this.tailStart = -1L;
            this.tailLength = 0;
          }
        }

        private void syncChannelPosition() throws IOException {
          if (channelPos != pos) {
            channel.position(pos);
            channelPos = pos;
          }
        }

        @Override
        public long getPos() {
          return pos;
        }

        @Override
        public void seek(long newPos) {
          this.pos = newPos;
        }

        @Override
        public int read() throws IOException {
          int n = read(singleByte, 0, 1);
          return n <= 0 ? -1 : (singleByte[0] & 0xFF);
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
          if (len == 0) {
            return 0;
          }
          if (canServeFromTail(pos)) {
            int tailOff = (int) (pos - tailStart);
            int avail = tailLength - tailOff;
            int toCopy = Math.min(len, avail);
            System.arraycopy(tailBuffer, tailOff, b, off, toCopy);
            pos += toCopy;
            return toCopy;
          }
          syncChannelPosition();
          ByteBuffer bb = ByteBuffer.wrap(b, off, len);
          int n = channel.read(bb);
          if (n > 0) {
            pos += n;
            channelPos += n;
          }
          return n;
        }

        @Override
        public int read(ByteBuffer buf) throws IOException {
          int rem = buf.remaining();
          if (rem == 0) {
            return 0;
          }
          if (canServeFromTail(pos)) {
            int tailOff = (int) (pos - tailStart);
            int avail = tailLength - tailOff;
            int toCopy = Math.min(rem, avail);
            buf.put(tailBuffer, tailOff, toCopy);
            pos += toCopy;
            return toCopy;
          }
          syncChannelPosition();
          int n = channel.read(buf);
          if (n > 0) {
            pos += n;
            channelPos += n;
          }
          return n;
        }

        @Override
        public void readFully(byte[] bytes) throws IOException {
          readFully(bytes, 0, bytes.length);
        }

        @Override
        public void readFully(byte[] bytes, int start, int len) throws IOException {
          int remaining = len;
          int offset = start;
          while (remaining > 0) {
            int n = read(bytes, offset, remaining);
            if (n < 0) {
              throw new EOFException("Reached EOF while reading " + len + " bytes");
            }
            offset += n;
            remaining -= n;
          }
        }

        @Override
        public void readFully(ByteBuffer buf) throws IOException {
          while (buf.hasRemaining()) {
            int n = read(buf);
            if (n < 0) {
              throw new EOFException("Reached EOF while filling ByteBuffer");
            }
          }
        }

        @Override
        public void close() throws IOException {
          channel.close();
        }
      }
    }
  }

  /** Creates a {@link Sink} that, for use with {@link FileIO#write}. */
  public static Sink sink(Schema schema) {
    return new AutoValue_ParquetIO_Sink.Builder()
        .setJsonSchema(schema.toString())
        .setCompressionCodec(CompressionCodecName.SNAPPY)
        .setRowGroupSize(ParquetWriter.DEFAULT_BLOCK_SIZE)
        .setPageSize(ParquetWriter.DEFAULT_PAGE_SIZE)
        .setEnableDictionary(ParquetWriter.DEFAULT_IS_DICTIONARY_ENABLED)
        .setEnableBloomFilter(ParquetProperties.DEFAULT_BLOOM_FILTER_ENABLED)
        .build();
  }

  /** Implementation of {@link #sink}. */
  @AutoValue
  public abstract static class Sink implements FileIO.Sink<GenericRecord> {

    abstract @Nullable String getJsonSchema();

    abstract CompressionCodecName getCompressionCodec();

    abstract @Nullable SerializableConfiguration getConfiguration();

    abstract int getRowGroupSize();

    abstract int getPageSize();

    abstract boolean getEnableDictionary();

    abstract boolean getEnableBloomFilter();

    abstract @Nullable ValueProvider<Integer> getMinRowCountForPageSizeCheck();

    abstract @Nullable ValueProvider<Integer> getMaxRowCountForPageSizeCheck();

    abstract @Nullable Class<? extends GenericData> getAvroDataModelClass();

    abstract Builder toBuilder();

    @AutoValue.Builder
    abstract static class Builder {
      abstract Builder setJsonSchema(String jsonSchema);

      abstract Builder setCompressionCodec(CompressionCodecName compressionCodec);

      abstract Builder setConfiguration(SerializableConfiguration configuration);

      abstract Builder setRowGroupSize(int rowGroupSize);

      abstract Builder setPageSize(int pageSize);

      abstract Builder setEnableDictionary(boolean enableDictionary);

      abstract Builder setEnableBloomFilter(boolean enableBloomFilter);

      abstract Builder setMinRowCountForPageSizeCheck(
          ValueProvider<Integer> minRowCountForPageSizeCheck);

      abstract Builder setMaxRowCountForPageSizeCheck(
          ValueProvider<Integer> maxRowCountForPageSizeCheck);

      abstract Builder setAvroDataModelClass(Class<? extends GenericData> modelClass);

      abstract Sink build();
    }

    /** Specifies compression codec. By default, CompressionCodecName.SNAPPY. */
    public Sink withCompressionCodec(CompressionCodecName compressionCodecName) {
      return toBuilder().setCompressionCodec(compressionCodecName).build();
    }

    /** Specify Hadoop configuration for ParquetWriter. */
    public Sink withConfiguration(Map<String, String> configuration) {
      checkArgument(configuration != null, "configuration can not be null");
      return toBuilder().setConfiguration(SerializableConfiguration.fromMap(configuration)).build();
    }

    /** Specify Hadoop configuration for ParquetWriter. */
    public Sink withConfiguration(Configuration configuration) {
      checkArgument(configuration != null, "configuration can not be null");
      return toBuilder().setConfiguration(new SerializableConfiguration(configuration)).build();
    }

    /** Specify row-group size; if not set or zero, a default is used by the underlying writer. */
    public Sink withRowGroupSize(int rowGroupSize) {
      checkArgument(rowGroupSize > 0, "rowGroupSize must be positive");
      return toBuilder().setRowGroupSize(rowGroupSize).build();
    }

    /** Specify the page size for the Parquet writer. Defaults to {@code 1 MB}. */
    public Sink withPageSize(int pageSize) {
      checkArgument(pageSize > 0, "pageSize must be positive");
      return toBuilder().setPageSize(pageSize).build();
    }

    /** Enable or disable dictionary encoding. Enabled by default. */
    public Sink withDictionaryEncoding(boolean enableDictionary) {
      return toBuilder().setEnableDictionary(enableDictionary).build();
    }

    /** Enable or disable bloom filters. Disabled by default. */
    public Sink withBloomFilterEnabled(boolean enableBloomFilter) {
      return toBuilder().setEnableBloomFilter(enableBloomFilter).build();
    }

    /**
     * Specify the minimum number of rows to write before a page size check is performed. The writer
     * buffers at least this many rows before checking whether the page size threshold has been
     * reached. With large rows, the default ({@code 100}) can cause excessive memory use; set a
     * lower value (e.g. {@code 1}) to flush pages more frequently.
     */
    public Sink withMinRowCountForPageSizeCheck(int minRowCountForPageSizeCheck) {
      checkArgument(
          minRowCountForPageSizeCheck > 0, "minRowCountForPageSizeCheck must be positive");
      return toBuilder()
          .setMinRowCountForPageSizeCheck(
              ValueProvider.StaticValueProvider.of(minRowCountForPageSizeCheck))
          .build();
    }

    /**
     * Like {@link #withMinRowCountForPageSizeCheck(int)}, but accepts a {@link ValueProvider} so
     * the value can be supplied at runtime (required for classic Dataflow templates).
     */
    public Sink withMinRowCountForPageSizeCheck(
        ValueProvider<Integer> minRowCountForPageSizeCheck) {
      checkNotNull(minRowCountForPageSizeCheck, "minRowCountForPageSizeCheck can not be null");
      if (minRowCountForPageSizeCheck.isAccessible()) {
        Integer value = minRowCountForPageSizeCheck.get();
        checkNotNull(value, "minRowCountForPageSizeCheck value cannot be null");
        checkArgument(value > 0, "minRowCountForPageSizeCheck must be positive");
      }
      return toBuilder().setMinRowCountForPageSizeCheck(minRowCountForPageSizeCheck).build();
    }

    /**
     * Specify the maximum number of rows to buffer before a page size check is forced. By default
     * Parquet estimates the next check from the average row size and may defer it (up to {@code
     * 10000} rows); a run of small rows followed by large rows can then let the column page buffer
     * overflow {@code Integer.MAX_VALUE} before the deferred check fires. Setting this (e.g. {@code
     * 1}) caps the interval so a check -- and flush -- happens at least this often regardless of
     * the estimate. Pair it with {@link #withMinRowCountForPageSizeCheck(int)} to bound the buffer
     * for tables whose row sizes vary widely.
     */
    public Sink withMaxRowCountForPageSizeCheck(int maxRowCountForPageSizeCheck) {
      checkArgument(
          maxRowCountForPageSizeCheck > 0, "maxRowCountForPageSizeCheck must be positive");
      return toBuilder()
          .setMaxRowCountForPageSizeCheck(
              ValueProvider.StaticValueProvider.of(maxRowCountForPageSizeCheck))
          .build();
    }

    /**
     * Like {@link #withMaxRowCountForPageSizeCheck(int)}, but accepts a {@link ValueProvider} so
     * the value can be supplied at runtime (required for classic Dataflow templates).
     */
    public Sink withMaxRowCountForPageSizeCheck(
        ValueProvider<Integer> maxRowCountForPageSizeCheck) {
      checkNotNull(maxRowCountForPageSizeCheck, "maxRowCountForPageSizeCheck can not be null");
      if (maxRowCountForPageSizeCheck.isAccessible()) {
        Integer value = maxRowCountForPageSizeCheck.get();
        checkNotNull(value, "maxRowCountForPageSizeCheck value cannot be null");
        checkArgument(value > 0, "maxRowCountForPageSizeCheck must be positive");
      }
      return toBuilder().setMaxRowCountForPageSizeCheck(maxRowCountForPageSizeCheck).build();
    }

    /**
     * Define the Avro data model; see {@link AvroParquetWriter.Builder#withDataModel(GenericData)}.
     */
    public Sink withAvroDataModel(GenericData model) {
      return toBuilder().setAvroDataModelClass(model.getClass()).build();
    }

    private static final int SINK_OUTPUT_BUFFER_SIZE = 256 * 1024;
    private transient @Nullable ParquetWriter<GenericRecord> writer;
    private transient @Nullable Schema cachedSchema;
    private transient @Nullable Configuration cachedConf;
    private transient @Nullable GenericData cachedDataModel;
    private transient @Nullable MessageType cachedParquetSchema;

    @Override
    public void open(WritableByteChannel channel) throws IOException {
      checkNotNull(getJsonSchema(), "Schema cannot be null");

      Schema schema = cachedSchema;
      if (schema == null) {
        schema = new Schema.Parser().parse(getJsonSchema());
        cachedSchema = schema;
      }
      Class<? extends GenericData> modelClass = getAvroDataModelClass();
      Configuration conf = cachedConf;
      if (conf == null) {
        conf = SerializableConfiguration.newConfiguration(getConfiguration());
        cachedConf = conf;
      }

      BeamParquetOutputFile beamParquetOutputFile =
          new BeamParquetOutputFile(
              new BufferedOutputStream(Channels.newOutputStream(channel), SINK_OUTPUT_BUFFER_SIZE));

      MessageType parquetSchema = cachedParquetSchema;
      if (parquetSchema == null) {
        parquetSchema = new org.apache.parquet.avro.AvroSchemaConverter(conf).convert(schema);
        cachedParquetSchema = parquetSchema;
      }

      FastAvroParquetWriteSupport.Builder builder =
          new FastAvroParquetWriteSupport.Builder(beamParquetOutputFile, schema)
              .withParquetSchema(parquetSchema)
              .withCompressionCodec(getCompressionCodec())
              .withWriteMode(OVERWRITE)
              .withConf(conf)
              .withRowGroupSize(getRowGroupSize())
              .withPageSize(getPageSize())
              .withDictionaryEncoding(getEnableDictionary())
              .withBloomFilterEnabled(getEnableBloomFilter())
              .withAllocator(PooledHeapByteBufferAllocator.INSTANCE);

      if (getCompressionCodec() == CompressionCodecName.ZSTD
          && conf.getInt(ZstandardCodec.PARQUET_COMPRESS_ZSTD_WORKERS, 0) == 0
          && ZstdSupport.isAvailable()) {
        int zstdLevel =
            conf.getInt(
                ZstandardCodec.PARQUET_COMPRESS_ZSTD_LEVEL,
                ZstandardCodec.DEFAULT_PARQUET_COMPRESS_ZSTD_LEVEL);
        builder =
            builder.withCodecFactory(new FastZstdCodecFactory(conf, getPageSize(), zstdLevel));
      }

      ValueProvider<Integer> minRowCountProvider = getMinRowCountForPageSizeCheck();
      if (minRowCountProvider != null) {
        Integer minRowCount = minRowCountProvider.get();
        if (minRowCount != null) {
          checkArgument(minRowCount > 0, "minRowCountForPageSizeCheck must be positive");
          builder = builder.withMinRowCountForPageSizeCheck(minRowCount);
        }
      }

      ValueProvider<Integer> maxRowCountProvider = getMaxRowCountForPageSizeCheck();
      if (maxRowCountProvider != null) {
        Integer maxRowCount = maxRowCountProvider.get();
        if (maxRowCount != null) {
          checkArgument(maxRowCount > 0, "maxRowCountForPageSizeCheck must be positive");
          builder = builder.withMaxRowCountForPageSizeCheck(maxRowCount);
        }
      }

      if (modelClass != null) {
        GenericData model = cachedDataModel;
        if (model == null) {
          try {
            model = buildModelObject(modelClass);
            cachedDataModel = model;
          } catch (ReflectiveOperationException e) {
            throw new IOException(
                "Couldn't set the specified Avro data model " + modelClass.getName(), e);
          }
        }
        builder.withDataModel(model);
      }
      this.writer = builder.build();
    }

    @Override
    public void write(GenericRecord element) throws IOException {
      checkNotNull(writer, "Writer cannot be null");
      writer.write(element);
    }

    @Override
    public void flush() throws IOException {
      // the only way to completely flush the output is to call writer.close() here
      writer.close();
    }

    private static class BeamParquetOutputFile implements OutputFile {

      private final OutputStream outputStream;

      BeamParquetOutputFile(OutputStream outputStream) {
        this.outputStream = outputStream;
      }

      @Override
      public PositionOutputStream create(long blockSizeHint) {
        return new BeamOutputStream(outputStream);
      }

      @Override
      public PositionOutputStream createOrOverwrite(long blockSizeHint) {
        return new BeamOutputStream(outputStream);
      }

      @Override
      public boolean supportsBlockSize() {
        return false;
      }

      @Override
      public long defaultBlockSize() {
        return 0;
      }
    }

    private static class BeamOutputStream extends PositionOutputStream {
      private long position = 0;
      private final OutputStream outputStream;

      private BeamOutputStream(OutputStream outputStream) {
        this.outputStream = outputStream;
      }

      @Override
      public long getPos() {
        return position;
      }

      @Override
      public void write(int b) throws IOException {
        position++;
        outputStream.write(b);
      }

      @Override
      public void write(byte[] b) throws IOException {
        write(b, 0, b.length);
      }

      @Override
      public void write(byte[] b, int off, int len) throws IOException {
        outputStream.write(b, off, len);
        position += len;
      }

      @Override
      public void flush() throws IOException {
        outputStream.flush();
      }

      @Override
      public void close() throws IOException {
        outputStream.close();
      }
    }
  }

  /** Returns a model object created using provided modelClass or null. */
  private static GenericData buildModelObject(@Nullable Class<? extends GenericData> modelClass)
      throws ReflectiveOperationException {
    return (modelClass == null) ? null : (GenericData) modelClass.getMethod("get").invoke(null);
  }

  /**
   * Passthrough function to provide seamless backward compatibility to ParquetIO's functionality.
   */
  @VisibleForTesting
  static final class GenericRecordPassthroughFn
      implements SerializableFunction<GenericRecord, GenericRecord> {

    private static final GenericRecordPassthroughFn singleton = new GenericRecordPassthroughFn();

    static GenericRecordPassthroughFn create() {
      return singleton;
    }

    @Override
    public GenericRecord apply(GenericRecord input) {
      return input;
    }

    /** Enforce singleton pattern, by disallowing construction with {@code new} operator. */
    private GenericRecordPassthroughFn() {}
  }

  /**
   * Bounded JVM-wide heap {@link ByteBufferAllocator} using 4 sub-buckets per power of two from 4
   * KiB to 4 MiB (~8% average internal fragmentation) to avoid repeated zero-filled {@code
   * byte[]} allocations in Parquet's {@code CapacityByteArrayOutputStream.addSlab} and {@code
   * ConcatenatingByteBufferCollector}.
   */
  @VisibleForTesting
  static final class PooledHeapByteBufferAllocator implements ByteBufferAllocator {
    private static final int MIN_SHIFT = 12; // 4 KiB
    private static final int MAX_SHIFT = 22; // 4 MiB
    private static final int MIN_SIZE = 1 << MIN_SHIFT;
    private static final int MAX_SIZE = 1 << MAX_SHIFT;
    private static final int NUM_BUCKETS = 1 + (MAX_SHIFT - MIN_SHIFT) * 4;
    private static final int[] BUCKET_SIZES = buildBucketSizes();

    static final PooledHeapByteBufferAllocator INSTANCE =
        new PooledHeapByteBufferAllocator(defaultMaxPooledBytes());

    @SuppressWarnings({"unchecked", "rawtypes"})
    private final ConcurrentLinkedQueue<byte[]>[] buckets = new ConcurrentLinkedQueue[NUM_BUCKETS];

    private final AtomicLong pooledBytes = new AtomicLong();
    private final long maxPooledBytes;

    PooledHeapByteBufferAllocator(long maxPooledBytes) {
      this.maxPooledBytes = maxPooledBytes;
      for (int i = 0; i < NUM_BUCKETS; i++) {
        buckets[i] = new ConcurrentLinkedQueue<>();
      }
    }

    private static long defaultMaxPooledBytes() {
      long maxMem = Runtime.getRuntime().maxMemory();
      return Math.max(32L * 1024 * 1024, Math.min(128L * 1024 * 1024, maxMem / 32));
    }

    private static int[] buildBucketSizes() {
      int[] sizes = new int[NUM_BUCKETS];
      sizes[0] = MIN_SIZE;
      int idx = 1;
      for (int shift = MIN_SHIFT; shift < MAX_SHIFT; shift++) {
        int step = 1 << (shift - 2);
        int base = 1 << shift;
        for (int sub = 1; sub <= 4; sub++) {
          sizes[idx++] = base + sub * step;
        }
      }
      return sizes;
    }

    @VisibleForTesting
    static int bucketFor(int size) {
      if (size <= MIN_SIZE) {
        return 0;
      }
      int msb = 31 - Integer.numberOfLeadingZeros(size - 1);
      int stepShift = msb - 2;
      int sub = ((size - 1) >>> stepShift) & 3;
      return 1 + ((msb - MIN_SHIFT) << 2) + sub;
    }

    @VisibleForTesting
    static int bucketSize(int bucket) {
      return BUCKET_SIZES[bucket];
    }

    @VisibleForTesting
    long getPooledBytes() {
      return pooledBytes.get();
    }

    @Override
    public ByteBuffer allocate(int size) {
      if (size < MIN_SIZE || size > MAX_SIZE) {
        return ByteBuffer.allocate(size);
      }
      int bucket = bucketFor(size);
      int cap = BUCKET_SIZES[bucket];
      byte[] arr = buckets[bucket].poll();
      if (arr != null) {
        pooledBytes.addAndGet(-cap);
      } else {
        arr = new byte[cap];
      }
      // Return a slice with capacity() == size while keeping array() == arr and arrayOffset() == 0
      // so release() recovers the full bucket-sized backing array.
      return size == cap ? ByteBuffer.wrap(arr) : ByteBuffer.wrap(arr, 0, size).slice();
    }

    @Override
    public void release(ByteBuffer b) {
      if (b == null || !b.hasArray() || b.arrayOffset() != 0) {
        return;
      }
      byte[] arr = b.array();
      int cap = arr.length;
      if (cap < MIN_SIZE || cap > MAX_SIZE) {
        return;
      }
      int bucket = bucketFor(cap);
      if (BUCKET_SIZES[bucket] != cap) {
        return;
      }
      if (pooledBytes.addAndGet(cap) <= maxPooledBytes) {
        buckets[bucket].offer(arr);
      } else {
        pooledBytes.addAndGet(-cap);
      }
    }

    @Override
    public boolean isDirect() {
      return false;
    }
  }

  /**
   * Isolated helper so {@code com.github.luben.zstd} (a {@code provided} dependency) is only linked
   * when present on the runtime classpath and ZSTD compression is requested.
   */
  private static final class ZstdSupport {
    private static final boolean AVAILABLE = detect();

    private static boolean detect() {
      try {
        Class.forName("com.github.luben.zstd.ZstdCompressCtx");
        return Helper.probe();
      } catch (Throwable t) {
        return false;
      }
    }

    static boolean isAvailable() {
      return AVAILABLE;
    }

    static long compressBound(int srcLen) {
      return Helper.compressBound(srcLen);
    }

    static Object createCtx(int level) {
      return Helper.createCtx(level);
    }

    static int compress(Object ctx, byte[] dst, byte[] src, int srcLen) {
      return Helper.compress(ctx, dst, src, srcLen);
    }

    static void closeCtx(Object ctx) {
      Helper.closeCtx(ctx);
    }

    private static final class Helper {
      static boolean probe() {
        return com.github.luben.zstd.Zstd.compressBound(64) > 0;
      }

      static long compressBound(int srcLen) {
        return com.github.luben.zstd.Zstd.compressBound(srcLen);
      }

      static Object createCtx(int level) {
        return new com.github.luben.zstd.ZstdCompressCtx().setLevel(level);
      }

      static int compress(Object ctx, byte[] dst, byte[] src, int srcLen) {
        return ((com.github.luben.zstd.ZstdCompressCtx) ctx)
            .compressByteArray(dst, 0, dst.length, src, 0, srcLen);
      }

      static void closeCtx(Object ctx) {
        ((com.github.luben.zstd.ZstdCompressCtx) ctx).close();
      }
    }
  }

  /**
   * {@link CompressionCodecFactory} that reuses a single-shot {@code ZstdCompressCtx} across all
   * pages of a {@link ParquetWriter} (at the exact configured ZSTD level), avoiding {@code
   * ZstandardCodec}'s per-page {@code ZstdOutputStream} allocation, finalizer registration,
   * per-byte {@code write(int)} JNI calls on page headers, and redundant {@code flush()} before
   * {@code close()}. All other codecs and decompressors delegate to {@link CodecFactory}.
   */
  private static final class FastZstdCodecFactory implements CompressionCodecFactory {
    private final CodecFactory delegate;
    private final int level;
    private @Nullable FastZstdBytesCompressor zstdCompressor;

    FastZstdCodecFactory(Configuration conf, int pageSize, int level) {
      this.delegate = new CodecFactory(conf, pageSize);
      this.level = level;
    }

    @Override
    public BytesInputCompressor getCompressor(CompressionCodecName codecName) {
      if (codecName == CompressionCodecName.ZSTD) {
        if (zstdCompressor == null) {
          zstdCompressor = new FastZstdBytesCompressor(delegate, level);
        }
        return zstdCompressor;
      }
      return delegate.getCompressor(codecName);
    }

    @Override
    public BytesInputDecompressor getDecompressor(CompressionCodecName codecName) {
      return delegate.getDecompressor(codecName);
    }

    @Override
    public void release() {
      try {
        if (zstdCompressor != null) {
          zstdCompressor.release();
          zstdCompressor = null;
        }
      } finally {
        delegate.release();
      }
    }
  }

  private static final class FastZstdBytesCompressor
      implements CompressionCodecFactory.BytesInputCompressor {
    private final CodecFactory fallbackFactory;
    private final int level;
    private final FixedByteArrayOutputStream gatherStream = new FixedByteArrayOutputStream();
    private @Nullable Object ctx;
    private @Nullable byte[] srcBuf;
    private @Nullable byte[] dstBuf;
    private boolean closed;

    FastZstdBytesCompressor(CodecFactory fallbackFactory, int level) {
      this.fallbackFactory = fallbackFactory;
      this.level = level;
    }

    @Override
    public BytesInput compress(BytesInput bytes) throws IOException {
      long sizeLong = bytes.size();
      if (sizeLong > Integer.MAX_VALUE) {
        return fallbackFactory.getCompressor(CompressionCodecName.ZSTD).compress(bytes);
      }
      int srcLen = (int) sizeLong;
      long boundLong = ZstdSupport.compressBound(srcLen);
      if (boundLong <= 0 || boundLong > Integer.MAX_VALUE) {
        return fallbackFactory.getCompressor(CompressionCodecName.ZSTD).compress(bytes);
      }
      int bound = (int) boundLong;
      byte[] src = this.srcBuf;
      if (src == null || src.length < srcLen) {
        src = new byte[srcLen];
        this.srcBuf = src;
      }
      gatherStream.reset(src);
      bytes.writeAllTo(gatherStream);

      byte[] dst = this.dstBuf;
      if (dst == null || dst.length < bound) {
        dst = new byte[bound];
        this.dstBuf = dst;
      }
      Object c = this.ctx;
      if (c == null) {
        c = ZstdSupport.createCtx(level);
        this.ctx = c;
      }
      int compressedLen = ZstdSupport.compress(c, dst, src, srcLen);
      // Avoid returning a view spanning the entire reusable dst array so BytesInput.toByteArray()
      // can never alias dst across subsequent compress() calls.
      if (compressedLen == dst.length) {
        return BytesInput.from(Arrays.copyOf(dst, compressedLen));
      }
      return BytesInput.from(dst, 0, compressedLen);
    }

    @Override
    public CompressionCodecName getCodecName() {
      return CompressionCodecName.ZSTD;
    }

    @Override
    public void release() {
      if (closed) {
        return;
      }
      closed = true;
      Object c = this.ctx;
      this.ctx = null;
      this.srcBuf = null;
      this.dstBuf = null;
      this.gatherStream.clear();
      if (c != null) {
        ZstdSupport.closeCtx(c);
      }
    }

    private static final class FixedByteArrayOutputStream extends OutputStream {
      private @Nullable byte[] buf;
      private int pos;

      void reset(byte[] target) {
        this.buf = target;
        this.pos = 0;
      }

      void clear() {
        this.buf = null;
        this.pos = 0;
      }

      @Override
      public void write(int b) {
        buf[pos++] = (byte) b;
      }

      @Override
      public void write(byte[] b, int off, int len) {
        System.arraycopy(b, off, buf, pos, len);
        pos += len;
      }
    }
  }

  /** Disallow construction of utility class. */
  private ParquetIO() {}
}
