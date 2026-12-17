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
package org.apache.beam.sdk.extensions.gcp.util;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;
import static org.apache.beam.sdk.io.FileSystemUtils.wildcardToRegexp;

import com.google.api.client.http.HttpContent;
import com.google.api.client.http.HttpExecuteInterceptor;
import com.google.api.client.http.HttpRequestInitializer;
import com.google.api.gax.paging.Page;
import com.google.auth.Credentials;
import com.google.auto.value.AutoValue;
import com.google.cloud.NoCredentials;
import com.google.cloud.ReadChannel;
import com.google.cloud.ServiceOptions;
import com.google.cloud.TransportOptions;
import com.google.cloud.WriteChannel;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.BucketInfo;
import com.google.cloud.storage.CopyWriter;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobField;
import com.google.cloud.storage.Storage.BlobGetOption;
import com.google.cloud.storage.Storage.BlobListOption;
import com.google.cloud.storage.Storage.BlobSourceOption;
import com.google.cloud.storage.Storage.BlobWriteOption;
import com.google.cloud.storage.Storage.BucketField;
import com.google.cloud.storage.Storage.BucketGetOption;
import com.google.cloud.storage.Storage.BucketTargetOption;
import com.google.cloud.storage.Storage.CopyRequest;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageBatchResult;
import com.google.cloud.storage.StorageChannelUtils;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.google.cloud.storage.StorageRetryStrategy;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SeekableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileAlreadyExistsException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import org.apache.beam.runners.core.metrics.GcpResourceIdentifiers;
import org.apache.beam.runners.core.metrics.MonitoringInfoConstants;
import org.apache.beam.runners.core.metrics.ServiceCallMetric;
import org.apache.beam.sdk.extensions.gcp.options.GcpOptions;
import org.apache.beam.sdk.extensions.gcp.options.GcsOptions;
import org.apache.beam.sdk.extensions.gcp.util.channels.CountingSeekableByteChannel;
import org.apache.beam.sdk.extensions.gcp.util.channels.CountingWritableByteChannel;
import org.apache.beam.sdk.extensions.gcp.util.gcsfs.GcsPath;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.MetricName;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.metrics.MetricsContainer;
import org.apache.beam.sdk.metrics.MetricsEnvironment;
import org.apache.beam.sdk.options.DefaultValueFactory;
import org.apache.beam.sdk.options.PipelineOptions;
import org.checkerframework.checker.nullness.qual.Nullable;

@SuppressFBWarnings(
    value = "CT_CONSTRUCTOR_THROW",
    justification =
        "Pre-existing finding, not triaged yet."
            + " Making the class final or moving the throwing code"
            + " into a static factory method may fix it.")
class GcsUtilV2 {
  private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(GcsUtilV2.class);

  /** Environment variable that selects the Google Cloud universe domain. */
  @VisibleForTesting static final String UNIVERSE_DOMAIN_ENV_VAR = "GOOGLE_CLOUD_UNIVERSE_DOMAIN";

  public static class GcsUtilFactory implements DefaultValueFactory<GcsUtilV2> {
    @Override
    public GcsUtilV2 create(PipelineOptions options) {
      // GcsOptions gcsOptions = options.as(GcsOptions.class);
      // Storage.Builder storageBuilder = Transport.newStorageClient(gcsOptions);
      return new GcsUtilV2(options);
    }
  }

  private final Storage storage;

  /**
   * The shared client. Every operation reaches it through this method, so that tests can substitute
   * a mocked client for a spied instance.
   */
  @VisibleForTesting
  Storage storage() {
    return storage;
  }

  private final @Nullable Integer uploadBufferSizeBytes;

  private final GcsUtilV1.GcsCountersOptions gcsCountersOptions;

  private final boolean gcsPerformanceMetrics;

  private final @Nullable String projectId;

  /** Maximum number of items to retrieve per Objects.List request. */
  private static final long MAX_LIST_BLOBS_PER_CALL = 1024;

  /** Maximum number of requests permitted in a GCS batch request. */
  private static final int MAX_REQUESTS_PER_BATCH = 100;

  /**
   * Upload chunk size applied when the pipeline does not ask for one. Mirrors gcsio's {@code
   * AsyncWriteChannelOptions} default, which java-storage does not share. Reference link:
   * https://github.com/GoogleCloudDataproc/hadoop-connectors/blob/v3.1.14/util/src/main/java/com/google/cloud/hadoop/util/AsyncWriteChannelOptions.java#L72
   */
  @VisibleForTesting
  static final int DEFAULT_UPLOAD_CHUNK_SIZE_BYTES =
      Runtime.getRuntime().maxMemory() < 512 * 1024 * 1024 ? 8 * 1024 * 1024 : 3 * 8 * 1024 * 1024;

  /**
   * Limit the number of bytes Cloud Storage will attempt to copy before responding to an individual
   * request. If you see Read Timeout errors, try reducing this value.
   */
  private static final long MEGABYTES_COPIED_PER_CHUNK = 2048L;

  /**
   * Default maximum number of files rewritten concurrently by {@link #copy} and {@link #move}, used
   * when {@link GcsOptions#getGcsMaxConcurrentRewrites} is unset.
   *
   * <p>A copy or move never uses more threads than it has files, so this only caps large ones, such
   * as the temp-to-final renames that finish a write of thousands of shards. There 128 brought the
   * rename time close to {@code GcsUtilV1}'s batched rewrites without any request being throttled.
   */
  private static final int DEFAULT_MAX_CONCURRENT_REWRITES = 128;

  /**
   * How long {@link #copy} and {@link #move} wait for in-flight rewrites to finish after a failure
   * before interrupting them.
   */
  private static final long REWRITE_TERMINATION_TIMEOUT_MINUTES = 5;

  /**
   * Starts the resumable upload sessions of {@link #create} in the background. Unbounded, so that a
   * burst of creates is never queued behind one another, and daemon, so that an abandoned upload
   * cannot keep the JVM alive.
   */
  private static final ExecutorService UPLOAD_SESSION_EXECUTOR =
      Executors.newCachedThreadPool(
          new ThreadFactoryBuilder()
              .setDaemon(true)
              .setNameFormat("gcsutil-v2-upload-session-%d")
              .build());

  /**
   * Executes full resumable-upload chunk PUTs in the background so callers can keep serializing the
   * next chunk in parallel, restoring the async pipelining of {@code GcsUtilV1}'s {@code
   * AsyncWriteChannel}.
   */
  private static final ExecutorService ASYNC_UPLOAD_EXECUTOR =
      Executors.newCachedThreadPool(
          new ThreadFactoryBuilder()
              .setDaemon(true)
              .setNameFormat("gcsutil-v2-async-upload-%d")
              .build());

  /**
   * JVM-wide cap (in MiB) on in-flight background upload buffers across all {@link
   * GcsWritableByteChannel} instances, preventing heap exhaustion when many dynamic-destination
   * writers are open concurrently. When exhausted, writes fall back cleanly to synchronous upload.
   */
  private static final Semaphore ASYNC_UPLOAD_MEMORY_MIB_PERMITS =
      new Semaphore(
          Math.max(32, (int) Math.min(512, Runtime.getRuntime().maxMemory() / (6L * 1024 * 1024))));

  private static final int MIN_ASYNC_UPLOAD_CHUNK_BYTES = 256 * 1024;
  private static final int MAX_ASYNC_STAGE_BYTES = 24 * 1024 * 1024;
  // Depth 6 * 24 MiB = 144 MiB absorbs a full 128 MiB Parquet row-group flush burst without
  // stalling the writer thread, while staying bounded by ASYNC_UPLOAD_MEMORY_MIB_PERMITS.
  private static final int MAX_QUEUED_CHUNKS_PER_CHANNEL = 6;
  // Keep a fixed 2 MiB read buffer set once before the first read. Do NOT call
  // ReadChannel.setChunkSize() mid-stream: BaseStorageReadChannel.setChunkSize invokes
  // maybeResetChannel(true), closing the live streaming HTTP GET and discarding the buffered
  // ByteBuffer (and 8 MiB upfront increases synchronous fill stalls and seek discard waste).
  private static final int DEFAULT_READ_CHUNK_SIZE_BYTES = 2 * 1024 * 1024;
  // BaseStorageReadChannel.seek() calls setByteRangeSpec() -> maybeResetChannel(false), which
  // closes the live streaming HTTP GET and clears the 2 MiB bufferHandle even on a 1-byte forward
  // seek. When the stream is already open, skip small forward seeks in place instead of reopening
  // a new HTTP Range request (matches Hadoop gcs-connector's in-place seek optimization).
  private static final int MAX_IN_PLACE_FORWARD_SKIP_BYTES = DEFAULT_READ_CHUNK_SIZE_BYTES;
  private static final int SKIP_BUFFER_SIZE_BYTES = 64 * 1024;

  /**
   * Executes background 1-chunk read-ahead for sequential {@link GcsSeekableByteChannel} reads so
   * GCS network fills overlap with caller decoding/processing (e.g. Avro/JSON/Text/Parquet).
   */
  private static final ExecutorService ASYNC_READ_EXECUTOR =
      Executors.newCachedThreadPool(
          new ThreadFactoryBuilder()
              .setDaemon(true)
              .setNameFormat("gcsutil-v2-async-read-%d")
              .build());

  /**
   * JVM-wide cap (in MiB) on in-flight and staged read-ahead buffers across all {@link
   * GcsSeekableByteChannel} instances. When exhausted, reads fall back cleanly to synchronous
   * reads.
   */
  @VisibleForTesting
  static final Semaphore ASYNC_READ_MEMORY_MIB_PERMITS =
      new Semaphore(
          Math.max(
              16, (int) Math.min(256, Runtime.getRuntime().maxMemory() / (12L * 1024 * 1024))));

  // Trigger async read-ahead only after a full 2 MiB of sequential reads so header reads (such as
  // 64 KiB Parquet footers or 256 KiB Avro header reads before seek(startOffset)) do not spawn
  // speculative 2 MiB prefetches that block seek()/close().
  @VisibleForTesting
  static final int ASYNC_READ_AHEAD_TRIGGER_BYTES = DEFAULT_READ_CHUNK_SIZE_BYTES;

  private static final int ASYNC_READ_AHEAD_CHUNK_BYTES = DEFAULT_READ_CHUNK_SIZE_BYTES;
  private static final int ASYNC_READ_AHEAD_PERMITS_MIB =
      ASYNC_READ_AHEAD_CHUNK_BYTES / (1024 * 1024);

  // Stripe large cold reads (>= 16 MiB, stream not yet opened) across up to 4 parallel bounded
  // HTTP Range GETs directly into slices of the caller's ByteBuffer (zero extra heap allocation).
  @VisibleForTesting static final int PARALLEL_READ_MIN_BYTES = 16 * 1024 * 1024;
  private static final int PARALLEL_READ_SLICE_BYTES = 6 * 1024 * 1024;
  private static final int PARALLEL_READ_MAX_SLICES = 4;

  @VisibleForTesting
  static final Semaphore PARALLEL_READ_CONCURRENCY =
      new Semaphore(Math.max(4, Math.min(16, Runtime.getRuntime().availableProcessors() * 4)));

  /** Maximum number of files rewritten concurrently by {@link #copy} and {@link #move}. */
  private final int maxConcurrentRewrites;

  GcsUtilV2(PipelineOptions options) {
    GcsOptions gcsOptions = options.as(GcsOptions.class);
    this.projectId = options.as(GcpOptions.class).getProject();
    StorageOptions.Builder storageOptionsBuilder =
        StorageOptions.newBuilder().setProjectId(this.projectId);

    // Use the pipeline's configured credentials rather than falling back to application default
    // credentials, so that --gcpCredentialFactoryClass, impersonation and explicit service account
    // keys are honored. A null credential means the pipeline opted out of authentication
    // (e.g. NoopCredentialFactory), which maps to NoCredentials for this client.
    Credentials credentials = gcsOptions.getGcpCredential();
    storageOptionsBuilder.setCredentials(
        credentials != null ? credentials : NoCredentials.getInstance());

    // GcsOptions#getGcsEndpoint may carry a service path (as the JSON client in Transport expects),
    // but this client derives its own path, so only the root is applicable here.
    String endpoint = gcsOptions.getGcsEndpoint();
    if (endpoint != null) {
      storageOptionsBuilder.setHost(rootUrlOf(endpoint));
    } else {
      // java-storage only takes the universe domain from StorageOptions; unlike the Google API
      // client used by GcsUtilV1, it ignores GOOGLE_CLOUD_UNIVERSE_DOMAIN and the credentials'
      // universe domain. Set it explicitly so that non-default universes (e.g. Trusted Partner
      // Cloud) resolve to their own storage endpoint instead of storage.googleapis.com.
      @Nullable String universeDomain =
          resolveUniverseDomain(System.getenv(UNIVERSE_DOMAIN_ENV_VAR), credentials);
      if (universeDomain != null) {
        storageOptionsBuilder.setUniverseDomain(universeDomain);
      }
    }

    // Use the process-wide shared HTTP transport rather than letting each client create its own, so
    // a new client reuses established connections instead of opening new ones on its first request.
    storageOptionsBuilder.setTransportOptions(
        new BufferedUploadHttpTransportOptions(
            StorageOptions.getDefaultHttpTransportOptions().toBuilder()
                .setHttpTransportFactory(Transport::getTransport)));
    // Use the uniform retry strategy so that unconditional deletes and overwrites (such as in
    // rewriteOne, remove, and removeBucket) also retry transient 5xx/429/408 storage errors,
    // matching GcsUtilV1's HttpRequestInitializer retry behavior.
    storageOptionsBuilder.setStorageRetryStrategy(
        StorageRetryStrategy.getUniformStorageRetryStrategy());

    storage = storageOptionsBuilder.build().getService();
    uploadBufferSizeBytes = gcsOptions.getGcsUploadBufferSizeBytes();
    this.gcsCountersOptions =
        GcsUtilV1.GcsCountersOptions.create(
            gcsOptions.getEnableBucketReadMetricCounter()
                ? gcsOptions.getGcsReadCounterPrefix()
                : null,
            gcsOptions.getEnableBucketWriteMetricCounter()
                ? gcsOptions.getGcsWriteCounterPrefix()
                : null);
    this.gcsPerformanceMetrics = Boolean.TRUE.equals(gcsOptions.getGcsPerformanceMetrics());

    Integer configuredMaxConcurrentRewrites = gcsOptions.getGcsMaxConcurrentRewrites();
    checkArgument(
        configuredMaxConcurrentRewrites == null || configuredMaxConcurrentRewrites > 0,
        "gcsMaxConcurrentRewrites must be positive, but was %s",
        configuredMaxConcurrentRewrites);
    this.maxConcurrentRewrites =
        configuredMaxConcurrentRewrites != null
            ? configuredMaxConcurrentRewrites
            : DEFAULT_MAX_CONCURRENT_REWRITES;
  }

  /**
   * Creates an integer consumer that updates the counter identified by a prefix and a bucket name.
   */
  private static Consumer<Integer> createCounterConsumer(String counterNamePrefix, String bucket) {
    return Metrics.counter(GcsUtil.class, String.format("%s_%s", counterNamePrefix, bucket))::inc;
  }

  /** Returns the {@link MetricsContainer} to attribute wire-byte counters to, if enabled. */
  @VisibleForTesting
  @Nullable MetricsContainer performanceMetricsContainer() {
    return gcsPerformanceMetrics ? MetricsEnvironment.getCurrentContainer() : null;
  }

  @VisibleForTesting
  WritableByteChannel wrapInCounting(
      WritableByteChannel writableByteChannel,
      String bucket,
      @Nullable MetricsContainer container) {
    Consumer<Integer> writeConsumer =
        Optional.ofNullable(gcsCountersOptions.getWriteCounterPrefix())
            .map(prefix -> createCounterConsumer(prefix, bucket))
            .orElse(null);

    if (this.gcsPerformanceMetrics && container != null) {
      Counter perfWriteCounter =
          container.getCounter(
              MetricName.named(GcsUtil.METRIC_NAMESPACE, "gcs_http_write_wire_bytes_sent"));
      Consumer<Integer> perfConsumer = perfWriteCounter::inc;
      writeConsumer = writeConsumer == null ? perfConsumer : writeConsumer.andThen(perfConsumer);
    }

    if (writeConsumer == null) {
      return writableByteChannel;
    }
    return new CountingWritableByteChannel(writableByteChannel, writeConsumer);
  }

  @VisibleForTesting
  SeekableByteChannel wrapInCounting(
      SeekableByteChannel seekableByteChannel,
      String bucket,
      @Nullable MetricsContainer container) {
    Consumer<Integer> readConsumer =
        Optional.ofNullable(gcsCountersOptions.getReadCounterPrefix())
            .map(prefix -> createCounterConsumer(prefix, bucket))
            .orElse(null);

    if (this.gcsPerformanceMetrics && container != null) {
      Counter perfReadCounter =
          container.getCounter(
              MetricName.named(GcsUtil.METRIC_NAMESPACE, "gcs_http_read_wire_bytes_received"));
      Consumer<Integer> perfConsumer = perfReadCounter::inc;
      readConsumer = readConsumer == null ? perfConsumer : readConsumer.andThen(perfConsumer);
    }

    if (readConsumer == null) {
      return seekableByteChannel;
    }
    return CountingSeekableByteChannel.createWithBytesReadConsumer(
        seekableByteChannel, readConsumer);
  }

  /** Builds the API request metric for {@code method} (e.g. {@code GcsGet}) on {@code bucket}. */
  private ServiceCallMetric serviceCallMetric(String method, String bucket) {
    HashMap<String, String> baseLabels = new HashMap<>();
    baseLabels.put(MonitoringInfoConstants.Labels.PTRANSFORM, "");
    baseLabels.put(MonitoringInfoConstants.Labels.SERVICE, "Storage");
    baseLabels.put(MonitoringInfoConstants.Labels.METHOD, method);
    baseLabels.put(
        MonitoringInfoConstants.Labels.RESOURCE, GcpResourceIdentifiers.cloudStorageBucket(bucket));
    baseLabels.put(MonitoringInfoConstants.Labels.GCS_PROJECT_ID, String.valueOf(projectId));
    baseLabels.put(MonitoringInfoConstants.Labels.GCS_BUCKET, bucket);
    return new ServiceCallMetric(MonitoringInfoConstants.Urns.API_REQUEST_COUNT, baseLabels);
  }

  /**
   * Coalesces {@code google-cloud-storage}'s 8 KiB {@code Channels.newChannel(out)} writes in
   * {@code RewindableContent$ByteBufferContent.writeTo} into 64 KiB writes on large {@code PUT}
   * uploads. Because 64 KiB exceeds {@code HttpURLConnection}'s internal 8 KiB {@link
   * BufferedOutputStream}, it passes straight through to JSSE's {@code SSLSocketImpl}, producing
   * full 16 KiB TLS 1.3 records instead of 8 KiB records (halving {@code write0} syscalls and
   * per-record AES-GCM framing overhead).
   */
  private static final int UPLOAD_STREAM_BUFFER_BYTES = 64 * 1024;

  @VisibleForTesting
  static final class BufferedWriteHttpContent implements HttpContent {
    private final HttpContent delegate;

    BufferedWriteHttpContent(HttpContent delegate) {
      this.delegate = delegate;
    }

    @Override
    public long getLength() throws IOException {
      return delegate.getLength();
    }

    @Override
    public String getType() {
      return delegate.getType();
    }

    @Override
    public boolean retrySupported() {
      return delegate.retrySupported();
    }

    @Override
    public void writeTo(OutputStream out) throws IOException {
      BufferedOutputStream bos = new BufferedOutputStream(out, UPLOAD_STREAM_BUFFER_BYTES);
      delegate.writeTo(bos);
      bos.flush();
    }
  }

  private static HttpRequestInitializer withBufferedUploadContent(HttpRequestInitializer delegate) {
    return request -> {
      delegate.initialize(request);
      HttpExecuteInterceptor prev = request.getInterceptor();
      request.setInterceptor(
          req -> {
            if (prev != null) {
              prev.intercept(req);
            }
            if ("PUT".equals(req.getRequestMethod())) {
              HttpContent content = req.getContent();
              if (content != null
                  && !(content instanceof BufferedWriteHttpContent)
                  && content.getLength() >= UPLOAD_STREAM_BUFFER_BYTES) {
                req.setContent(new BufferedWriteHttpContent(content));
              }
            }
          });
    };
  }

  private static final class BufferedUploadHttpTransportOptions extends HttpTransportOptions {
    private static final long serialVersionUID = 1L;

    BufferedUploadHttpTransportOptions(HttpTransportOptions.Builder builder) {
      super(builder);
    }

    @Override
    public HttpRequestInitializer getHttpRequestInitializer(ServiceOptions<?, ?> serviceOptions) {
      return withBufferedUploadContent(super.getHttpRequestInitializer(serviceOptions));
    }

    @Override
    public boolean equals(@Nullable Object obj) {
      if (this == obj) {
        return true;
      }
      return obj instanceof BufferedUploadHttpTransportOptions && super.equals(obj);
    }

    @Override
    public int hashCode() {
      return Objects.hash(BufferedUploadHttpTransportOptions.class, super.hashCode());
    }
  }

  /**
   * {@link HttpTransportOptions} that wraps the request initializer so that HTTP-level counters
   * (request counts, request shape, and status classes) are incremented against a pre-bound {@link
   * MetricsContainer}.
   *
   * <p>The container is bound eagerly rather than resolved per request because requests may execute
   * on background threads, where {@link MetricsEnvironment#getCurrentContainer} would not resolve
   * to the step that initiated the operation.
   */
  private static class MetricsHttpTransportOptions extends HttpTransportOptions {
    private static final long serialVersionUID = 1L;

    // Not serializable, and only meaningful in the process that created it.
    private final transient @Nullable MetricsContainer container;
    private final boolean isWrite;

    MetricsHttpTransportOptions(
        HttpTransportOptions base, @Nullable MetricsContainer container, boolean isWrite) {
      super(base.toBuilder());
      this.container = container;
      this.isWrite = isWrite;
    }

    @Override
    public HttpRequestInitializer getHttpRequestInitializer(ServiceOptions<?, ?> serviceOptions) {
      // withMetricsContainer returns the delegate unchanged when the container is null, which is
      // also the case after deserialization.
      return Transport.withMetricsContainer(
          withBufferedUploadContent(super.getHttpRequestInitializer(serviceOptions)),
          container,
          isWrite);
    }

    @Override
    public boolean equals(@Nullable Object obj) {
      if (this == obj) {
        return true;
      }
      if (!(obj instanceof MetricsHttpTransportOptions)) {
        return false;
      }
      if (!super.equals(obj)) {
        return false;
      }
      MetricsHttpTransportOptions other = (MetricsHttpTransportOptions) obj;
      return isWrite == other.isWrite && Objects.equals(container, other.container);
    }

    @Override
    public int hashCode() {
      return Objects.hash(super.hashCode(), container, isWrite);
    }
  }

  /**
   * Returns a client whose HTTP requests are counted against {@code container}, or the shared
   * client when HTTP metrics are not being collected.
   *
   * <p>A distinct client is required because the interceptors are installed on the transport, which
   * is fixed when the client is built. This mirrors {@code GcsUtilV1}, which likewise builds a
   * scoped client per operation while performance metrics are enabled.
   */
  private final Cache<MetricsContainer, Storage> readMetricsStorageCache =
      CacheBuilder.newBuilder()
          .weakKeys()
          .maximumSize(32)
          .expireAfterAccess(5, TimeUnit.MINUTES)
          .build();

  private final Cache<MetricsContainer, Storage> writeMetricsStorageCache =
      CacheBuilder.newBuilder()
          .weakKeys()
          .maximumSize(32)
          .expireAfterAccess(5, TimeUnit.MINUTES)
          .build();

  @VisibleForTesting
  Storage storageWithHttpMetrics(@Nullable MetricsContainer container, boolean isWrite) {
    if (container == null) {
      return storage();
    }
    Storage baseStorage = storage();
    StorageOptions options = baseStorage.getOptions();
    TransportOptions transportOptions = options.getTransportOptions();
    if (!(transportOptions instanceof HttpTransportOptions)) {
      // A non-HTTP transport (e.g. gRPC) has no HttpRequestInitializer to wrap.
      return baseStorage;
    }
    Cache<MetricsContainer, Storage> cache =
        isWrite ? writeMetricsStorageCache : readMetricsStorageCache;
    Storage cached = cache.getIfPresent(container);
    if (cached != null) {
      return cached;
    }
    Storage scoped =
        options.toBuilder()
            .setTransportOptions(
                new MetricsHttpTransportOptions(
                    (HttpTransportOptions) transportOptions, container, isWrite))
            .build()
            .getService();
    cache.put(container, scoped);
    return scoped;
  }

  /** Returns the {@code scheme://host[:port]} prefix of {@code endpoint}, discarding any path. */
  private static String rootUrlOf(String endpoint) {
    try {
      URL url = new URL(endpoint);
      return url.getProtocol()
          + "://"
          + url.getHost()
          + (url.getPort() > 0 ? ":" + url.getPort() : "");
    } catch (MalformedURLException e) {
      throw new IllegalArgumentException("Invalid gcsEndpoint URL: " + endpoint, e);
    }
  }

  /**
   * Returns the non-default universe domain to use for the storage client, or null for the default
   * universe ({@code googleapis.com}).
   *
   * <p>{@code envUniverseDomain} (the value of {@code GOOGLE_CLOUD_UNIVERSE_DOMAIN}) takes
   * precedence; otherwise the credentials' universe domain is used. This matches how the Google API
   * client libraries, and Beam's Python SDK, resolve the universe domain.
   */
  @VisibleForTesting
  static @Nullable String resolveUniverseDomain(
      @Nullable String envUniverseDomain, @Nullable Credentials credentials) {
    String universeDomain = envUniverseDomain == null ? "" : envUniverseDomain.trim();
    if (universeDomain.isEmpty() && credentials != null) {
      try {
        universeDomain = credentials.getUniverseDomain();
      } catch (IOException e) {
        LOG.warn(
            "Unable to determine the universe domain of the credentials; using the default.", e);
        return null;
      }
    }
    if (universeDomain == null
        || universeDomain.isEmpty()
        || Credentials.GOOGLE_DEFAULT_UNIVERSE.equals(universeDomain)) {
      return null;
    }
    return universeDomain;
  }

  // AccessDeniedException/FileAlreadyExistsException permit a null "other" argument, and these
  // exceptions permit a null detail message, but the JDK constructor stubs are not annotated for
  // nullness.
  @SuppressWarnings("nullness")
  private static IOException translateStorageException(GcsPath gcsPath, StorageException e) {
    switch (e.getCode()) {
      case 403:
        return new AccessDeniedException(gcsPath.toString(), null, e.getMessage());
      case 404:
        return new FileNotFoundException(e.getMessage());
      case 409:
        return new FileAlreadyExistsException(gcsPath.toString(), null, e.getMessage());
      default:
        return new IOException(e);
    }
  }

  private IOException translateStorageException(
      String bucketName, @Nullable String blobName, StorageException e) {
    return translateStorageException(GcsPath.fromComponents(bucketName, blobName), e);
  }

  public Blob getBlob(GcsPath gcsPath, BlobGetOption... options) throws IOException {
    return getBlob(storage(), gcsPath, options);
  }

  /** As {@link #getBlob(GcsPath, BlobGetOption...)}, but issued through a specific client. */
  private Blob getBlob(Storage client, GcsPath gcsPath, BlobGetOption... options)
      throws IOException {
    try {
      Blob blob = client.get(gcsPath.getBucket(), gcsPath.getObject(), options);
      if (blob == null) {
        throw new FileNotFoundException(
            String.format("The specified file does not exist: %s", gcsPath.toString()));
      }
      return blob;
    } catch (StorageException e) {
      throw translateStorageException(gcsPath, e);
    }
  }

  public long fileSize(GcsPath gcsPath) throws IOException {
    return getBlob(gcsPath, BlobGetOption.fields(BlobField.SIZE)).getSize();
  }

  /** A class that holds either a {@link Blob} or an {@link IOException}. */
  @AutoValue
  public abstract static class BlobResult {

    /** Returns the {@link Blob}. */
    public abstract @Nullable Blob blob();

    /** Returns the {@link IOException}. */
    public abstract @Nullable IOException ioException();

    @VisibleForTesting
    public static BlobResult create(Blob blob) {
      return new AutoValue_GcsUtilV2_BlobResult(checkNotNull(blob, "blob"), null /* ioException */);
    }

    @VisibleForTesting
    public static BlobResult create(IOException ioException) {
      return new AutoValue_GcsUtilV2_BlobResult(
          null /* blob */, checkNotNull(ioException, "ioException"));
    }
  }

  private BlobResult getBlobResult(GcsPath path, BlobGetOption... options) {
    try {
      return BlobResult.create(getBlob(path, options));
    } catch (IOException e) {
      return BlobResult.create(e);
    }
  }

  public List<BlobResult> getBlobs(Iterable<GcsPath> gcsPaths, BlobGetOption... options)
      throws IOException {

    List<BlobResult> results = new ArrayList<>();

    for (List<GcsPath> pathPartition :
        Lists.partition(Lists.newArrayList(gcsPaths), MAX_REQUESTS_PER_BATCH)) {
      if (pathPartition.size() == 1) {
        // Avoid unretried multipart StorageBatch.submit() for single-path lookups so the
        // client's configured retry strategy handles transient transport errors.
        results.add(getBlobResult(pathPartition.get(0), options));
        continue;
      }

      // Create a new empty batch every time
      StorageBatch batch = storage().batch();
      List<StorageBatchResult<Blob>> batchResultFutures = new ArrayList<>();

      for (GcsPath path : pathPartition) {
        batchResultFutures.add(batch.get(path.getBucket(), path.getObject(), options));
      }
      try {
        batch.submit();
      } catch (StorageException e) {
        if (e.isRetryable()) {
          // StorageBatch.submit() does not retry transient transport failures (such as
          // SocketTimeoutException); fall back to individual get() calls so the client's
          // retry strategy can retry them.
          for (GcsPath path : pathPartition) {
            results.add(getBlobResult(path, options));
          }
          continue;
        }
        throw translateStorageException(pathPartition.get(0), e);
      }

      for (int i = 0; i < batchResultFutures.size(); i++) {
        GcsPath path = pathPartition.get(i);
        StorageBatchResult<Blob> future = batchResultFutures.get(i);
        try {
          Blob blob;
          try {
            blob = future.get();
          } catch (StorageException e) {
            if (!e.isRetryable()) {
              throw e;
            }
            // StorageBatch.submit() does not retry individual sub-requests inside a multipart
            // batch when one fails with a transient 5xx/429 error; fall back to an individual
            // get() so the client's retry strategy can retry it.
            blob = storage().get(path.getBucket(), path.getObject(), options);
          }
          if (blob != null) {
            results.add(BlobResult.create(blob));
          } else {
            results.add(
                BlobResult.create(
                    new FileNotFoundException(
                        String.format("The specified file does not exist: %s", path.toString()))));
          }
        } catch (StorageException e) {
          results.add(BlobResult.create(translateStorageException(path, e)));
        }
      }
    }
    return results;
  }

  /** Lists {@link Blob}s given the {@code bucket}, {@code prefix}, {@code pageToken}. */
  public Page<Blob> listBlobs(
      String bucket,
      String prefix,
      @Nullable String pageToken,
      @Nullable String delimiter,
      BlobListOption... options)
      throws IOException {
    List<BlobListOption> blobListOptions = new ArrayList<>();
    blobListOptions.add(BlobListOption.pageSize(MAX_LIST_BLOBS_PER_CALL));
    if (pageToken != null) {
      blobListOptions.add(BlobListOption.pageToken(pageToken));
    }
    if (prefix != null) {
      blobListOptions.add(BlobListOption.prefix(prefix));
    }
    if (delimiter != null) {
      blobListOptions.add(BlobListOption.delimiter(delimiter));
    }
    if (options != null && options.length > 0) {
      for (BlobListOption option : options) {
        blobListOptions.add(option);
      }
    }

    try {
      return storage().list(bucket, blobListOptions.toArray(new BlobListOption[0]));
    } catch (StorageException e) {
      throw translateStorageException(bucket, prefix, e);
    }
  }

  public Page<Blob> listBlobs(
      String bucket, String prefix, @Nullable String pageToken, BlobListOption... options)
      throws IOException {
    return listBlobs(bucket, prefix, pageToken, null, options);
  }

  /**
   * Expands a pattern into matched paths. The pattern path may contain globs, which are expanded in
   * the result. For patterns that only match a single object, we ensure that the object exists.
   */
  public List<GcsPath> expand(GcsPath gcsPattern) throws IOException {
    // Handle Non-Wildcard Path
    if (!GcsPath.isWildcard(gcsPattern)) {
      try {
        // Use a get request to fetch the metadata of the object, and ignore the return value.
        // The request has strong global consistency.
        getBlob(gcsPattern, BlobGetOption.fields(BlobField.NAME));
        return ImmutableList.of(gcsPattern);
      } catch (FileNotFoundException e) {
        // If the path was not found, return an empty list.
        return ImmutableList.of();
      }
    }

    // Handle Wildcard Path
    // TODO: check out BlobListOption.matchGlob() for a similar function.
    String prefix = GcsPath.getNonWildcardPrefix(gcsPattern.getObject());
    Pattern p = Pattern.compile(wildcardToRegexp(gcsPattern.getObject()));

    LOG.debug(
        "matching files in bucket {}, prefix {} against pattern {}",
        gcsPattern.getBucket(),
        prefix,
        p.toString());

    List<GcsPath> results = new ArrayList<>();
    Page<Blob> blobs =
        listBlobs(
            gcsPattern.getBucket(),
            prefix,
            null,
            BlobListOption.fields(BlobField.NAME, BlobField.BUCKET));
    // Iterate through all elements page by page (lazily)
    for (Blob b : blobs.iterateAll()) {
      String name = b.getName();
      // Filter objects based on the regex. Skip directories, which end with a slash.
      if (p.matcher(name).matches() && !name.endsWith("/")) {
        LOG.debug("Matched object: {}", name);
        results.add(GcsPath.fromComponents(b.getBucket(), b.getName()));
      }
    }
    return results;
  }

  public enum MissingStrategy {
    FAIL_IF_MISSING,
    SKIP_IF_MISSING,
  }

  public void remove(Iterable<GcsPath> paths, MissingStrategy strategy) throws IOException {
    for (List<GcsPath> pathPartition :
        Lists.partition(Lists.newArrayList(paths), MAX_REQUESTS_PER_BATCH)) {

      // Create a new empty batch every time
      StorageBatch batch = storage().batch();
      List<StorageBatchResult<Boolean>> batchResultFutures = new ArrayList<>();

      for (GcsPath path : pathPartition) {
        batchResultFutures.add(batch.delete(path.getBucket(), path.getObject()));
      }
      batch.submit();

      for (int i = 0; i < batchResultFutures.size(); i++) {
        GcsPath path = pathPartition.get(i);
        StorageBatchResult<Boolean> future = batchResultFutures.get(i);
        try {
          Boolean deleted;
          try {
            deleted = future.get();
          } catch (StorageException e) {
            if (!e.isRetryable()) {
              throw e;
            }
            // StorageBatch.submit() does not retry individual sub-requests inside a multipart
            // batch when one fails with a transient 5xx/429 error; fall back to an individual
            // delete() so the client's retry strategy can retry it.
            deleted = storage().delete(BlobId.of(path.getBucket(), path.getObject()));
          }
          if (!Boolean.TRUE.equals(deleted)) {
            if (strategy == MissingStrategy.FAIL_IF_MISSING) {
              throw new FileNotFoundException(
                  String.format("The specified file does not exist: %s", path.toString()));
            } else {
              LOG.warn("Ignoring failed deletion on file {}.", path.toString());
            }
          }
        } catch (StorageException e) {
          throw translateStorageException(path, e);
        }
      }
    }
  }

  public enum OverwriteStrategy {
    FAIL_IF_EXISTS, // Fail if target exists
    SKIP_IF_EXISTS, // Skip if target exists
    SAFE_OVERWRITE, // Overwrite only if the generation matches (atomic)
    ALWAYS_OVERWRITE // Overwrite regardless of state
  }

  private void rewriteHelper(
      Iterable<GcsPath> srcPaths,
      Iterable<GcsPath> dstPaths,
      boolean deleteSrc,
      MissingStrategy srcMissing,
      OverwriteStrategy dstOverwrite)
      throws IOException {
    List<GcsPath> srcList = Lists.newArrayList(srcPaths);
    List<GcsPath> dstList = Lists.newArrayList(dstPaths);
    checkArgument(
        srcList.size() == dstList.size(),
        "Number of source files %s must equal number of destination files %s",
        srcList.size(),
        dstList.size());

    if (srcList.isEmpty()) {
      return;
    }
    if (srcList.size() == 1) {
      // Nothing to overlap, so skip the thread pool.
      rewriteOne(srcList.get(0), dstList.get(0), deleteSrc, srcMissing, dstOverwrite);
      return;
    }

    // Each file costs up to three dependent round trips (target lookup, rewrite, source delete),
    // and java-storage cannot batch rewrites, so issue the files concurrently instead.
    int numThreads = Math.min(srcList.size(), maxConcurrentRewrites);
    ExecutorService executor =
        Executors.newFixedThreadPool(
            numThreads,
            new ThreadFactoryBuilder()
                .setDaemon(true)
                .setNameFormat("gcsutil-v2-rewrite-%d")
                .build());
    // Requests run on the pool's threads, so carry the caller's container over to them.
    MetricsContainer container = MetricsEnvironment.getCurrentContainer();
    List<Future<Void>> futures = new ArrayList<>(srcList.size());
    try {
      for (int i = 0; i < srcList.size(); i++) {
        GcsPath srcPath = srcList.get(i);
        GcsPath dstPath = dstList.get(i);
        futures.add(
            executor.submit(
                () -> {
                  if (container != null) {
                    try (Closeable scope = MetricsEnvironment.scopedMetricsContainer(container)) {
                      rewriteOne(srcPath, dstPath, deleteSrc, srcMissing, dstOverwrite);
                    }
                  } else {
                    rewriteOne(srcPath, dstPath, deleteSrc, srcMissing, dstOverwrite);
                  }
                  return null;
                }));
      }

      // Like the sequential loop this replaces, stop at the first failure: files not yet started
      // are cancelled, while the ones already in flight are allowed to finish (awaited below).
      @Nullable Throwable failure = null;
      for (Future<Void> future : futures) {
        try {
          future.get();
        } catch (CancellationException e) {
          // Cancelled below after an earlier failure.
        } catch (ExecutionException e) {
          Throwable cause = e.getCause() != null ? e.getCause() : e;
          if (failure == null) {
            failure = cause;
            for (Future<Void> other : futures) {
              other.cancel(false);
            }
          } else {
            failure.addSuppressed(cause);
          }
        }
      }
      if (failure != null) {
        // Rethrow as is, so that callers still see the specific type (e.g. FileNotFoundException,
        // FileAlreadyExistsException, AccessDeniedException) the sequential version threw.
        if (failure instanceof IOException) {
          throw (IOException) failure;
        }
        if (failure instanceof RuntimeException) {
          throw (RuntimeException) failure;
        }
        if (failure instanceof Error) {
          throw (Error) failure;
        }
        throw new IOException("Error rewriting objects", failure);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted while rewriting objects", e);
    } finally {
      // A cancelled future reports done even if its task is still running, so wait for the pool
      // itself: no file is left mid-rewrite when this method returns. If the wait times out or the
      // caller is interrupted (including above), stop waiting and interrupt the in-flight rewrites.
      executor.shutdown();
      try {
        if (!executor.awaitTermination(REWRITE_TERMINATION_TIMEOUT_MINUTES, TimeUnit.MINUTES)) {
          LOG.warn(
              "Timed out after {} minutes waiting for in-flight GCS rewrites to finish; "
                  + "interrupting them. Some objects may be left partially copied or moved.",
              REWRITE_TERMINATION_TIMEOUT_MINUTES);
          executor.shutdownNow();
        }
      } catch (InterruptedException e) {
        executor.shutdownNow();
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Rewrites a single object, then deletes the source if {@code deleteSrc}. */
  private void rewriteOne(
      GcsPath srcPath,
      GcsPath dstPath,
      boolean deleteSrc,
      MissingStrategy srcMissing,
      OverwriteStrategy dstOverwrite)
      throws IOException {
    BlobId srcId = BlobId.of(srcPath.getBucket(), srcPath.getObject());
    BlobId dstId = BlobId.of(dstPath.getBucket(), dstPath.getObject());

    CopyRequest.Builder copyRequestBuilder =
        CopyRequest.newBuilder()
            .setSource(srcId)
            .setMegabytesCopiedPerChunk(MEGABYTES_COPIED_PER_CHUNK);

    if (dstOverwrite == OverwriteStrategy.ALWAYS_OVERWRITE) {
      copyRequestBuilder.setTarget(dstId);
    } else if (dstOverwrite == OverwriteStrategy.SKIP_IF_EXISTS
        || dstOverwrite == OverwriteStrategy.FAIL_IF_EXISTS) {
      // Enforce target non-existence atomically via conditional rewrite precondition, avoiding an
      // extra storage.get(dstId) round-trip per file.
      copyRequestBuilder.setTarget(dstId, Storage.BlobTargetOption.doesNotExist());
    } else {
      // SAFE_OVERWRITE requires reading the current generation of the target blob.
      BlobInfo existingTarget;
      try {
        existingTarget = storage().get(dstId);
      } catch (StorageException e) {
        throw translateStorageException(dstPath, e);
      }

      if (existingTarget == null) {
        copyRequestBuilder.setTarget(dstId, Storage.BlobTargetOption.doesNotExist());
      } else if (dstOverwrite == OverwriteStrategy.SAFE_OVERWRITE) {
        copyRequestBuilder.setTarget(
            dstId, Storage.BlobTargetOption.generationMatch(existingTarget.getGeneration()));
      } else {
        throw new IllegalStateException("Unknown OverwriteStrategy: " + dstOverwrite);
      }
    }

    try {
      CopyWriter copyWriter = storage().copy(copyRequestBuilder.build());
      copyWriter.getResult();

      if (deleteSrc) {
        if (!storage().delete(srcId)) {
          // This may happen if the source file is deleted by another process after copy.
          LOG.warn(
              "Source file {} could not be deleted after move to {}. It may not have existed.",
              srcPath,
              dstPath);
        }
      }
    } catch (StorageException e) {
      if (e.getCode() == 412) {
        if (dstOverwrite == OverwriteStrategy.SKIP_IF_EXISTS) {
          LOG.warn("Ignoring rewriting from {} to {} because target exists.", srcPath, dstPath);
          return;
        } else if (dstOverwrite == OverwriteStrategy.FAIL_IF_EXISTS) {
          throw new FileAlreadyExistsException(
              srcPath.toString(),
              dstPath.toString(),
              "Target object already exists and strategy is FAIL_IF_EXISTS");
        }
      }
      if (e.getCode() == 404 && srcMissing == MissingStrategy.SKIP_IF_MISSING) {
        LOG.warn(
            "Ignoring rewriting from {} to {} because source does not exist.", srcPath, dstPath);
        return;
      }
      throw translateStorageException(srcPath, e);
    }
  }

  public void copy(
      Iterable<GcsPath> srcPaths, Iterable<GcsPath> dstPaths, OverwriteStrategy strategy)
      throws IOException {
    rewriteHelper(srcPaths, dstPaths, false, MissingStrategy.FAIL_IF_MISSING, strategy);
  }

  public void move(
      Iterable<GcsPath> srcPaths,
      Iterable<GcsPath> dstPaths,
      MissingStrategy srcMissing,
      OverwriteStrategy dstOverwrite)
      throws IOException {
    rewriteHelper(srcPaths, dstPaths, true, srcMissing, dstOverwrite);
  }

  /** Get the {@link Bucket} from Cloud Storage path or propagates an exception. */
  public Bucket getBucket(GcsPath path, BucketGetOption... options) throws IOException {
    String bucketName = path.getBucket();
    try {
      Bucket bucket = storage().get(bucketName, options);
      if (bucket == null) {
        throw new FileNotFoundException(
            String.format("The specified bucket does not exist: gs://%s", bucketName));
      }
      return bucket;
    } catch (StorageException e) {
      throw translateStorageException(bucketName, null, e);
    }
  }

  /**
   * Returns whether the GCS bucket exists and is accessible. This will return false if the bucket
   * does not exist or is inaccessible due to permissions; any other failure is propagated, as
   * {@link GcsUtilV1} does.
   */
  public boolean bucketAccessible(GcsPath path) throws IOException {
    try {
      // Fetch only the name field to minimize data transfer
      getBucket(path, BucketGetOption.fields(BucketField.NAME));
      return true;
    } catch (AccessDeniedException | FileNotFoundException e) {
      return false;
    }
  }

  /**
   * Checks whether the GCS bucket exists. Similar to {@link #bucketAccessible(GcsPath)}, but throws
   * exception if the bucket is inaccessible due to permissions or does not exist.
   */
  public void verifyBucketAccessible(GcsPath path) throws IOException {
    // Fetch only the name field to minimize data transfer
    getBucket(path, BucketGetOption.fields(BucketField.NAME));
  }

  /**
   * Returns the project number of the project which owns this bucket. If the bucket exists, it must
   * be accessible otherwise the permissions exception will be propagated. If the bucket does not
   * exist, an exception will be thrown.
   */
  public long bucketProject(GcsPath path) throws IOException {
    Bucket bucket = getBucket(path, BucketGetOption.fields(BucketField.PROJECT));
    return bucket.getProject().longValue();
  }

  public void createBucket(BucketInfo bucketInfo, BucketTargetOption... options)
      throws IOException {
    createBucket(null, bucketInfo, options);
  }

  /**
   * As {@link #createBucket(BucketInfo, BucketTargetOption...)}, but creates the bucket in the
   * given project instead of the one this instance is configured with.
   */
  public void createBucket(
      @Nullable String projectId, BucketInfo bucketInfo, BucketTargetOption... options)
      throws IOException {
    Storage client = storage();
    if (projectId != null && !projectId.equals(this.projectId)) {
      // The owning project is a property of the client rather than of the insert request, so
      // asking for a different one means deriving a client for it. The derived client shares the
      // credentials, host and transport of the original.
      client = storage().getOptions().toBuilder().setProjectId(projectId).build().getService();
    }
    try {
      client.create(bucketInfo, options);
    } catch (StorageException e) {
      throw translateStorageException(bucketInfo.getName(), null, e);
    }
  }

  public void removeBucket(BucketInfo bucketInfo) throws IOException {
    try {
      if (!storage().delete(bucketInfo.getName())) {
        throw new FileNotFoundException(
            String.format("The specified bucket does not exist: gs://%s", bucketInfo.getName()));
      }
    } catch (StorageException e) {
      throw translateStorageException(bucketInfo.getName(), null, e);
    }
  }

  /**
   * A bridge that allows a GCS ReadChannel to behave as a SeekableByteChannel, with in-place small
   * forward skips and double-buffered 1-chunk async read-ahead for sequential streams.
   */
  @VisibleForTesting
  static class GcsSeekableByteChannel implements SeekableByteChannel {
    private final ReadChannel reader;
    private final java.util.function.@Nullable Supplier<ReadChannel> readerFactory;
    private final long size;
    private long position = 0;
    // Actual position of `reader` when nextFuture == null.
    private long readerPosition = 0;
    private boolean streamOpen = false;
    private boolean readerEof = false;
    private boolean closed = false;
    private long sequentialBytesRead = 0;
    private byte @Nullable [] skipBuffer;

    // Double-buffered async read-ahead state (accessed only by the caller thread; `reader` is owned
    // exclusively by the background prefetch task while nextFuture != null).
    private @Nullable ByteBuffer curBuf;
    private int curBufPermits = 0;
    private @Nullable Future<ByteBuffer> nextFuture;
    private int nextFuturePermits = 0;
    private long nextFutureStartPos = -1L;

    GcsSeekableByteChannel(ReadChannel reader, long size) {
      this(reader, size, null);
    }

    GcsSeekableByteChannel(
        ReadChannel reader,
        long size,
        java.util.function.@Nullable Supplier<ReadChannel> readerFactory) {
      this.reader = reader;
      this.size = size;
      this.readerFactory = readerFactory;
      this.position = 0;
      this.readerPosition = 0;
    }

    private static void readRangeExact(
        ReadChannel rc, long startOffset, long endOffset, ByteBuffer slice) throws IOException {
      rc.setChunkSize(DEFAULT_READ_CHUNK_SIZE_BYTES);
      rc.seek(startOffset);
      rc.limit(endOffset);
      while (slice.hasRemaining()) {
        int n = StorageChannelUtils.blockingFillFrom(slice, rc);
        if (n <= 0) {
          throw new IOException(
              "Unexpected EOF during parallel GCS range read at ["
                  + startOffset
                  + ", "
                  + endOffset
                  + "); remaining="
                  + slice.remaining());
        }
      }
    }

    private int tryReadParallel(ByteBuffer dst) throws IOException {
      java.util.function.Supplier<ReadChannel> factory = this.readerFactory;
      int rem = dst.remaining();
      if (streamOpen
          || factory == null
          || rem < PARALLEL_READ_MIN_BYTES
          || this.position + rem > this.size) {
        return -1;
      }
      int desiredSlices = Math.min(PARALLEL_READ_MAX_SLICES, rem / PARALLEL_READ_SLICE_BYTES);
      int extraPermits = 0;
      for (int i = 1; i < desiredSlices; i++) {
        if (PARALLEL_READ_CONCURRENCY.tryAcquire()) {
          extraPermits++;
        } else {
          break;
        }
      }
      if (extraPermits == 0) {
        return -1;
      }
      int slices = extraPermits + 1;
      int baseSliceLen = rem / slices;
      int dstBase = dst.position();
      long fileBase = this.position;
      List<Future<Void>> futures = new ArrayList<>(extraPermits);
      Throwable firstError = null;
      try {
        for (int i = 1; i < slices; i++) {
          int off = i * baseSliceLen;
          int len = (i == slices - 1) ? (rem - off) : baseSliceLen;
          long sliceStart = fileBase + off;
          long sliceEnd = sliceStart + len;
          ByteBuffer sliceBuf = dst.duplicate();
          sliceBuf.position(dstBase + off);
          sliceBuf.limit(dstBase + off + len);
          try {
            futures.add(
                ASYNC_READ_EXECUTOR.submit(
                    () -> {
                      try (ReadChannel rc = factory.get()) {
                        readRangeExact(rc, sliceStart, sliceEnd, sliceBuf);
                      } finally {
                        PARALLEL_READ_CONCURRENCY.release();
                      }
                      return null;
                    }));
          } catch (Throwable submitErr) {
            PARALLEL_READ_CONCURRENCY.release(slices - i);
            throw submitErr;
          }
        }
        // Read slice 0 on the calling thread.
        ByteBuffer slice0 = dst.duplicate();
        slice0.position(dstBase);
        slice0.limit(dstBase + baseSliceLen);
        try (ReadChannel rc = factory.get()) {
          readRangeExact(rc, fileBase, fileBase + baseSliceLen, slice0);
        }
      } catch (Throwable t) {
        firstError = t;
      } finally {
        boolean interrupted = false;
        for (Future<Void> f : futures) {
          while (true) {
            try {
              f.get();
              break;
            } catch (InterruptedException ie) {
              interrupted = true;
            } catch (ExecutionException ee) {
              if (firstError == null) {
                firstError = ee.getCause() != null ? ee.getCause() : ee;
              }
              break;
            } catch (CancellationException ce) {
              if (firstError == null) {
                firstError = ce;
              }
              break;
            }
          }
        }
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
      }
      if (firstError != null) {
        if (firstError instanceof IOException) {
          throw (IOException) firstError;
        }
        if (firstError instanceof RuntimeException) {
          throw (RuntimeException) firstError;
        }
        if (firstError instanceof Error) {
          throw (Error) firstError;
        }
        throw new IOException("Parallel GCS range read failed", firstError);
      }
      dst.position(dstBase + rem);
      this.position += rem;
      this.readerPosition = this.position;
      this.sequentialBytesRead += rem;
      if (this.position >= this.size) {
        this.readerEof = true;
      } else {
        this.reader.seek(this.position);
      }
      return rem;
    }

    private static ByteBuffer fillBuffer(ReadChannel reader, ByteBuffer buf) throws IOException {
      buf.clear();
      while (buf.hasRemaining()) {
        int n = StorageChannelUtils.blockingFillFrom(buf, reader);
        if (n <= 0) {
          break;
        }
      }
      buf.flip();
      return buf;
    }

    private static void releaseReadPermits(int permits) {
      if (permits > 0) {
        ASYNC_READ_MEMORY_MIB_PERMITS.release(permits);
      }
    }

    private void releaseCurBuf() {
      if (curBufPermits > 0) {
        ASYNC_READ_MEMORY_MIB_PERMITS.release(curBufPermits);
        curBufPermits = 0;
      }
      curBuf = null;
    }

    private void maybeStartPrefetch(@Nullable ByteBuffer recycle, int recyclePermits) {
      if (closed || nextFuture != null || readerEof || readerPosition >= size) {
        releaseReadPermits(recyclePermits);
        return;
      }
      ByteBuffer buf = recycle;
      int permits = recyclePermits;
      if (buf == null) {
        if (!ASYNC_READ_MEMORY_MIB_PERMITS.tryAcquire(ASYNC_READ_AHEAD_PERMITS_MIB)) {
          return;
        }
        permits = ASYNC_READ_AHEAD_PERMITS_MIB;
        buf = ByteBuffer.allocate(ASYNC_READ_AHEAD_CHUNK_BYTES);
      }
      final ByteBuffer target = buf;
      this.nextFutureStartPos = this.readerPosition;
      this.nextFuturePermits = permits;
      try {
        this.nextFuture = ASYNC_READ_EXECUTOR.submit(() -> fillBuffer(reader, target));
      } catch (Throwable t) {
        this.nextFuture = null;
        this.nextFuturePermits = 0;
        releaseReadPermits(permits);
        throw t;
      }
    }

    /**
     * Waits for an in-flight prefetch and returns the filled (flipped) buffer. The caller takes
     * ownership of the returned buffer's permits (saved in {@code permitsOut[0]}). On {@link
     * InterruptedException}, {@link #nextFuture} remains set so {@link #close()} can drain it and
     * release permits without touching {@link #reader} concurrently.
     */
    private ByteBuffer awaitNextFuture(int[] permitsOut) throws IOException {
      Future<ByteBuffer> f = nextFuture;
      if (f == null) {
        throw new IllegalStateException("No prefetch in flight");
      }
      int permits = nextFuturePermits;
      long startPos = nextFutureStartPos;
      ByteBuffer filled;
      try {
        filled = f.get();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new InterruptedIOException("Interrupted while awaiting GCS read-ahead");
      } catch (ExecutionException e) {
        nextFuture = null;
        nextFuturePermits = 0;
        releaseReadPermits(permits);
        Throwable cause = e.getCause();
        if (cause instanceof IOException) {
          throw (IOException) cause;
        }
        if (cause instanceof RuntimeException) {
          throw (RuntimeException) cause;
        }
        throw new IOException("GCS read-ahead failed", cause);
      } catch (CancellationException e) {
        nextFuture = null;
        nextFuturePermits = 0;
        releaseReadPermits(permits);
        throw new IOException("GCS read-ahead cancelled", e);
      }
      nextFuture = null;
      nextFuturePermits = 0;
      int bytesRead = filled.remaining();
      if (bytesRead > 0) {
        this.readerPosition = startPos + bytesRead;
        this.streamOpen = true;
      } else {
        this.readerEof = true;
      }
      permitsOut[0] = permits;
      return filled;
    }

    /** Cancels or waits for any in-flight prefetch to finish and discards its buffer/error. */
    private void discardNextFuture() throws InterruptedIOException {
      Future<ByteBuffer> f = nextFuture;
      if (f == null) {
        return;
      }
      int permits = nextFuturePermits;
      f.cancel(false);
      try {
        f.get();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new InterruptedIOException("Interrupted while discarding GCS read-ahead");
      } catch (ExecutionException | CancellationException ignored) {
        // Discarding prefetched bytes ahead of a seek or close.
      }
      nextFuture = null;
      nextFuturePermits = 0;
      releaseReadPermits(permits);
    }

    @Override
    public int read(ByteBuffer dst) throws IOException {
      if (closed) {
        throw new ClosedChannelException();
      }
      if (!dst.hasRemaining()) {
        return 0;
      }
      int totalRead = 0;
      while (dst.hasRemaining()) {
        ByteBuffer cb = this.curBuf;
        if (cb != null && cb.hasRemaining()) {
          int n = Math.min(dst.remaining(), cb.remaining());
          int oldLimit = cb.limit();
          cb.limit(cb.position() + n);
          dst.put(cb);
          cb.limit(oldLimit);
          this.position += n;
          this.sequentialBytesRead += n;
          totalRead += n;
          continue;
        }
        if (nextFuture != null) {
          int[] permitsOut = new int[1];
          ByteBuffer finished = awaitNextFuture(permitsOut);
          int finishedPermits = permitsOut[0];
          if (!finished.hasRemaining()) {
            releaseReadPermits(finishedPermits);
            releaseCurBuf();
            return totalRead > 0 ? totalRead : -1;
          }
          ByteBuffer recycle = this.curBuf;
          int recyclePermits = this.curBufPermits;
          this.curBuf = finished;
          this.curBufPermits = finishedPermits;
          // Only launch the next background read when `finished` satisfies the remainder of `dst`;
          // for larger reads, let the next iteration read directly into `dst` with zero extra copy.
          if (dst.remaining() <= finished.remaining()) {
            maybeStartPrefetch(recycle, recyclePermits);
          } else {
            releaseReadPermits(recyclePermits);
          }
          continue;
        }
        if (readerEof) {
          releaseCurBuf();
          return totalRead > 0 ? totalRead : -1;
        }
        int parallelRead = tryReadParallel(dst);
        if (parallelRead > 0) {
          totalRead += parallelRead;
          continue;
        }
        int n = StorageChannelUtils.blockingFillFrom(dst, reader);
        if (n <= 0) {
          readerEof = true;
          releaseCurBuf();
          return totalRead > 0 ? totalRead : -1;
        }
        this.position += n;
        this.readerPosition += n;
        this.streamOpen = true;
        this.sequentialBytesRead += n;
        totalRead += n;
      }
      if (nextFuture == null && sequentialBytesRead >= ASYNC_READ_AHEAD_TRIGGER_BYTES) {
        ByteBuffer recycle = null;
        int recyclePermits = 0;
        if (curBuf != null && !curBuf.hasRemaining()) {
          recycle = curBuf;
          recyclePermits = curBufPermits;
          curBuf = null;
          curBufPermits = 0;
        }
        maybeStartPrefetch(recycle, recyclePermits);
      }
      return totalRead;
    }

    @Override
    public SeekableByteChannel position(long newPosition) throws IOException {
      checkArgument(newPosition >= 0, "Position must be non-negative: %s", newPosition);
      if (closed) {
        throw new ClosedChannelException();
      }
      if (newPosition == this.position) {
        return this;
      }
      long delta = newPosition - this.position;
      if (delta > 0 && curBuf != null && curBuf.hasRemaining()) {
        if (delta <= curBuf.remaining()) {
          curBuf.position(curBuf.position() + (int) delta);
          this.position = newPosition;
          return this;
        }
        int rem = curBuf.remaining();
        curBuf.position(curBuf.limit());
        this.position += rem;
        delta -= rem;
      }
      if (nextFuture != null) {
        if (delta > 0 && delta <= MAX_IN_PLACE_FORWARD_SKIP_BYTES && newPosition < this.size) {
          int[] permitsOut = new int[1];
          ByteBuffer finished = null;
          try {
            finished = awaitNextFuture(permitsOut);
          } catch (InterruptedIOException e) {
            throw e;
          } catch (IOException ignored) {
            // Fall through to reader.seek(newPosition); the next read surfaces any real error.
            finished = null;
          }
          if (finished != null) {
            int finishedPermits = permitsOut[0];
            if (delta <= finished.remaining()) {
              finished.position(finished.position() + (int) delta);
              this.position = newPosition;
              ByteBuffer recycle = this.curBuf;
              int recyclePermits = this.curBufPermits;
              this.curBuf = finished;
              this.curBufPermits = finishedPermits;
              maybeStartPrefetch(recycle, recyclePermits);
              return this;
            }
            int rem = finished.remaining();
            this.position += rem;
            delta -= rem;
            releaseReadPermits(finishedPermits);
          } else {
            // Prefetch failed; force a clean reader.seek(newPosition) below.
            this.streamOpen = false;
          }
        } else {
          discardNextFuture();
          releaseCurBuf();
          seekUnderlying(newPosition);
          return this;
        }
      }
      releaseCurBuf();
      if (streamOpen
          && delta > 0
          && delta <= MAX_IN_PLACE_FORWARD_SKIP_BYTES
          && newPosition < this.size) {
        byte[] buf = this.skipBuffer;
        if (buf == null) {
          buf = new byte[SKIP_BUFFER_SIZE_BYTES];
          this.skipBuffer = buf;
        }
        ByteBuffer bb = ByteBuffer.wrap(buf);
        long remaining = delta;
        while (remaining > 0) {
          bb.clear();
          if (remaining < buf.length) {
            bb.limit((int) remaining);
          }
          int n = StorageChannelUtils.blockingFillFrom(bb, reader);
          if (n <= 0) {
            break;
          }
          remaining -= n;
          this.position += n;
          this.readerPosition += n;
        }
        if (remaining == 0) {
          return this;
        }
      }
      seekUnderlying(newPosition);
      return this;
    }

    private void seekUnderlying(long newPosition) throws IOException {
      reader.seek(newPosition);
      this.position = newPosition;
      this.readerPosition = newPosition;
      this.streamOpen = false;
      this.readerEof = false;
      this.sequentialBytesRead = 0;
    }

    @Override
    public long position() throws IOException {
      return this.position;
    }

    @Override
    public long size() throws IOException {
      return size;
    }

    @Override
    public SeekableByteChannel truncate(long size) throws IOException {
      throw new UnsupportedOperationException(
          "GcsSeekableByteChannels are read-only and cannot be truncated.");
    }

    @Override
    public int write(ByteBuffer src) throws IOException {
      throw new UnsupportedOperationException(
          "GcsSeekableByteChannel are read-only and does not support writing.");
    }

    @Override
    public boolean isOpen() {
      return !closed && (nextFuture != null || reader.isOpen());
    }

    @Override
    public void close() throws IOException {
      if (closed) {
        return;
      }
      closed = true;
      boolean interrupted = false;
      try {
        Future<ByteBuffer> f = nextFuture;
        if (f != null) {
          int permits = nextFuturePermits;
          nextFuture = null;
          nextFuturePermits = 0;
          f.cancel(false);
          try {
            f.get();
          } catch (InterruptedException e) {
            interrupted = true;
            f.cancel(true);
          } catch (ExecutionException | CancellationException ignored) {
            // Closing channel; discard background prefetch result.
          } finally {
            releaseReadPermits(permits);
          }
        }
        releaseCurBuf();
        if (reader.isOpen()) {
          reader.close();
        }
      } finally {
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
      }
    }
  }

  public SeekableByteChannel open(GcsPath path, BlobSourceOption... sourceOptions)
      throws IOException {
    ServiceCallMetric serviceCallMetric = serviceCallMetric("GcsGet", path.getBucket());
    MetricsContainer container = performanceMetricsContainer();
    try {
      Storage client = storageWithHttpMetrics(container, false);
      Blob blob = getBlob(client, path, BlobGetOption.fields(BlobField.SIZE, BlobField.GENERATION));
      BlobId pinnedBlobId = blob.getBlobId();
      ReadChannel reader = client.reader(pinnedBlobId, sourceOptions);
      // Buffer GCS reads in fixed 2 MiB chunks (set once before opening the underlying stream;
      // see DEFAULT_READ_CHUNK_SIZE_BYTES).
      reader.setChunkSize(DEFAULT_READ_CHUNK_SIZE_BYTES);
      serviceCallMetric.call("ok");
      java.util.function.Supplier<ReadChannel> readerFactory =
          () -> client.reader(pinnedBlobId, sourceOptions);
      return wrapInCounting(
          new GcsSeekableByteChannel(reader, blob.getSize(), readerFactory),
          path.getBucket(),
          container);
    } catch (FileNotFoundException e) {
      // getBlob reports a missing object as a FileNotFoundException rather than a
      // StorageException, so record its status here like GcsUtilV1 does.
      serviceCallMetric.call(404);
      throw e;
    } catch (StorageException e) {
      serviceCallMetric.call(e.getCode());
      throw translateStorageException(path, e);
    }
  }

  /**
   * A bridge that allows a GCS WriteChannel to behave as a WritableByteChannel.
   *
   * <p>The WriteChannel is opened in the background, because java-storage starts the resumable
   * upload session with a blocking request when it opens one. Waiting for it on the first write, or
   * on close, rather than in {@link #create} lets that request overlap with the caller's own work,
   * as gcsio does for {@code GcsUtilV1}. A failure to start the session surfaces there instead.
   */
  private static class GcsWritableByteChannel implements WritableByteChannel {
    private static final class PendingChunk {
      final byte[] buf;
      final int len;
      final int permits;

      PendingChunk(byte[] buf, int len, int permits) {
        this.buf = buf;
        this.len = len;
        this.permits = permits;
      }
    }

    private final Future<WriteChannel> pendingWriter;
    private @Nullable WriteChannel resolvedWriter;
    private final GcsPath gcsPath;
    private final int stageCapacity;
    private byte @Nullable [] stageBuf;
    private int stagePos = 0;
    private boolean hasSubmittedChunk = false;
    private final Object queueLock = new Object();
    private final ArrayDeque<PendingChunk> uploadQueue = new ArrayDeque<>();
    private final ArrayDeque<byte[]> freeBuffers = new ArrayDeque<>();
    private boolean drainRunning = false;
    private volatile @Nullable Throwable asyncFailure;
    private boolean closed = false;
    // Set when the upload session could not be started (it failed, or waiting for it was
    // interrupted). There is then nothing to finalize, and the failure has already been reported.
    private boolean sessionFailed = false;
    // Set when a chunk write failed so close() does not attempt to finalize a truncated object.
    private boolean uploadFailed = false;

    GcsWritableByteChannel(Future<WriteChannel> pendingWriter, GcsPath gcsPath, int chunkSize) {
      this.pendingWriter = pendingWriter;
      this.gcsPath = gcsPath;
      this.stageCapacity =
          chunkSize >= MIN_ASYNC_UPLOAD_CHUNK_BYTES
              ? Math.min(chunkSize, MAX_ASYNC_STAGE_BYTES)
              : 0;
    }

    /** Waits for the upload session to start and returns its channel. */
    private WriteChannel writer() throws IOException {
      WriteChannel w = resolvedWriter;
      if (w != null) {
        return w;
      }
      try {
        w = pendingWriter.get();
        resolvedWriter = w;
        return w;
      } catch (InterruptedException e) {
        sessionFailed = true;
        Thread.currentThread().interrupt();
        pendingWriter.cancel(true);
        throw new InterruptedIOException("Interrupted while starting the upload to " + gcsPath);
      } catch (CancellationException e) {
        // Only cancelled above, by an earlier interrupted wait, which abandoned the upload.
        sessionFailed = true;
        throw new InterruptedIOException(
            "The upload to " + gcsPath + " was abandoned after an earlier interrupt");
      } catch (ExecutionException e) {
        sessionFailed = true;
        throw unwrapCause(e.getCause(), "Failed to start the upload to " + gcsPath);
      }
    }

    private IOException unwrapCause(@Nullable Throwable cause, String fallbackMessage)
        throws IOException {
      if (cause instanceof StorageException) {
        throw translateStorageException(gcsPath, (StorageException) cause);
      }
      if (cause instanceof IOException) {
        throw (IOException) cause;
      }
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      return new IOException(fallbackMessage, cause);
    }

    private void writeFully(WriteChannel w, ByteBuffer buf) throws IOException {
      while (buf.hasRemaining()) {
        int n = w.write(buf);
        if (n == 0) {
          break;
        }
      }
    }

    private void rethrowIfAsyncFailedLocked() throws IOException {
      Throwable t = asyncFailure;
      if (t != null) {
        uploadFailed = true;
        throw unwrapCause(t, "Failed while uploading to " + gcsPath);
      }
    }

    private void awaitAllInFlight() throws IOException {
      synchronized (queueLock) {
        while (drainRunning || !uploadQueue.isEmpty()) {
          try {
            queueLock.wait();
          } catch (InterruptedException e) {
            uploadFailed = true;
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted while uploading to " + gcsPath);
          }
        }
        rethrowIfAsyncFailedLocked();
      }
    }

    private void drainLoop(WriteChannel w) {
      while (true) {
        PendingChunk chunk;
        synchronized (queueLock) {
          chunk = uploadQueue.pollFirst();
          if (chunk == null) {
            drainRunning = false;
            queueLock.notifyAll();
            return;
          }
        }
        try {
          try {
            writeFully(w, ByteBuffer.wrap(chunk.buf, 0, chunk.len));
          } finally {
            ASYNC_UPLOAD_MEMORY_MIB_PERMITS.release(chunk.permits);
          }
        } catch (Throwable t) {
          synchronized (queueLock) {
            if (asyncFailure == null) {
              asyncFailure = t;
            }
            PendingChunk rem;
            while ((rem = uploadQueue.pollFirst()) != null) {
              ASYNC_UPLOAD_MEMORY_MIB_PERMITS.release(rem.permits);
            }
            freeBuffers.clear();
            drainRunning = false;
            queueLock.notifyAll();
          }
          return;
        }
        synchronized (queueLock) {
          if (chunk.buf.length == stageCapacity && freeBuffers.isEmpty()) {
            freeBuffers.addLast(chunk.buf);
          }
          queueLock.notifyAll();
        }
      }
    }

    private void ensureStageCapacity(int minNeeded) {
      int target = Math.min(minNeeded, stageCapacity);
      byte[] buf = stageBuf;
      if (buf != null && buf.length >= target) {
        return;
      }
      if (buf == null) {
        synchronized (queueLock) {
          byte[] recycled = freeBuffers.pollFirst();
          if (recycled != null) {
            stageBuf = recycled;
            return;
          }
        }
      }
      int newCap;
      if (buf == null) {
        // Once a full chunk has already been submitted, allocate subsequent buffers at full
        // stageCapacity immediately to avoid repeated doubling copies.
        newCap = hasSubmittedChunk ? stageCapacity : Math.max(4096, target);
      } else {
        newCap = Math.max(buf.length << 1, target);
      }
      newCap = Math.min(newCap, stageCapacity);
      byte[] grown = new byte[newCap];
      if (buf != null && stagePos > 0) {
        System.arraycopy(buf, 0, grown, 0, stagePos);
      }
      stageBuf = grown;
    }

    private void submitStageBuffer(WriteChannel w) throws IOException {
      byte[] toUpload = stageBuf;
      int uploadLen = stagePos;
      if (toUpload == null || uploadLen == 0) {
        return;
      }
      stageBuf = null;
      stagePos = 0;
      hasSubmittedChunk = true;
      int permits = Math.max(1, (uploadLen + (1 << 20) - 1) >> 20);
      synchronized (queueLock) {
        while (uploadQueue.size() >= MAX_QUEUED_CHUNKS_PER_CHANNEL && asyncFailure == null) {
          try {
            queueLock.wait();
          } catch (InterruptedException e) {
            uploadFailed = true;
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted while uploading to " + gcsPath);
          }
        }
        rethrowIfAsyncFailedLocked();
        if (ASYNC_UPLOAD_MEMORY_MIB_PERMITS.tryAcquire(permits)) {
          uploadQueue.addLast(new PendingChunk(toUpload, uploadLen, permits));
          if (!drainRunning) {
            drainRunning = true;
            try {
              ASYNC_UPLOAD_EXECUTOR.execute(() -> drainLoop(w));
            } catch (RuntimeException e) {
              drainRunning = false;
              PendingChunk rem;
              while ((rem = uploadQueue.pollFirst()) != null) {
                ASYNC_UPLOAD_MEMORY_MIB_PERMITS.release(rem.permits);
              }
              queueLock.notifyAll();
              // Fall through to synchronous upload below.
            }
          }
          if (drainRunning) {
            return;
          }
        }
      }
      // Global async memory budget exhausted (or executor rejected): drain any queued chunks first
      // to preserve strict FIFO ordering on the resumable upload session, then write synchronously.
      awaitAllInFlight();
      try {
        writeFully(w, ByteBuffer.wrap(toUpload, 0, uploadLen));
        if (toUpload.length == stageCapacity) {
          synchronized (queueLock) {
            if (freeBuffers.isEmpty()) {
              freeBuffers.addLast(toUpload);
            }
          }
        }
      } catch (StorageException e) {
        uploadFailed = true;
        throw translateStorageException(gcsPath, e);
      } catch (IOException e) {
        uploadFailed = true;
        throw e;
      }
    }

    @Override
    public int write(ByteBuffer src) throws IOException {
      if (closed) {
        throw new ClosedChannelException();
      }
      if (uploadFailed) {
        throw new IOException("The upload to " + gcsPath + " already failed");
      }
      WriteChannel w = writer();
      if (stageCapacity == 0) {
        try {
          return w.write(src);
        } catch (StorageException e) {
          uploadFailed = true;
          throw translateStorageException(gcsPath, e);
        }
      }
      if (asyncFailure != null) {
        synchronized (queueLock) {
          rethrowIfAsyncFailedLocked();
        }
      }
      int total = src.remaining();
      while (src.hasRemaining()) {
        int space = stageCapacity - stagePos;
        int toCopy = Math.min(src.remaining(), space);
        ensureStageCapacity(stagePos + toCopy);
        byte[] buf = stageBuf;
        if (buf == null) {
          throw new IllegalStateException("Stage buffer not allocated");
        }
        src.get(buf, stagePos, toCopy);
        stagePos += toCopy;
        if (stagePos == stageCapacity) {
          submitStageBuffer(w);
        }
      }
      return total;
    }

    @Override
    public boolean isOpen() {
      return !closed;
    }

    @Override
    public void close() throws IOException {
      if (closed) {
        return;
      }
      closed = true;
      try {
        if (sessionFailed || uploadFailed) {
          // An earlier write already reported a session-start or chunk-upload failure; do not
          // attempt to finalize a missing or truncated upload.
          return;
        }
        awaitAllInFlight();
        WriteChannel w = writer();
        if (stagePos > 0 && stageBuf != null) {
          int tailLen = stagePos;
          stagePos = 0;
          try {
            writeFully(w, ByteBuffer.wrap(stageBuf, 0, tailLen));
          } catch (StorageException e) {
            uploadFailed = true;
            throw translateStorageException(gcsPath, e);
          } catch (IOException e) {
            uploadFailed = true;
            throw e;
          }
        }
        // The upload is finalized here, so this is where a failed precondition surfaces.
        try {
          w.close();
        } catch (StorageException e) {
          throw translateStorageException(gcsPath, e);
        }
      } finally {
        stageBuf = null;
        stagePos = 0;
        synchronized (queueLock) {
          freeBuffers.clear();
        }
      }
    }
  }

  public WritableByteChannel create(
      GcsPath path, GcsUtilV1.CreateOptions options, BlobWriteOption... writeOptions)
      throws IOException {
    ServiceCallMetric serviceCallMetric = serviceCallMetric("GcsInsert", path.getBucket());
    MetricsContainer container = performanceMetricsContainer();
    try {
      // Define the metadata for the new object
      BlobInfo.Builder builder = BlobInfo.newBuilder(path.getBucket(), path.getObject());
      String type = options.getContentType();
      if (type != null) {
        builder.setContentType(type);
      }

      BlobInfo blobInfo = builder.build();

      Storage client = storageWithHttpMetrics(container, true);
      List<BlobWriteOption> writeOptionList = new ArrayList<>(Arrays.asList(writeOptions));
      if (options.getExpectFileToNotExist()) {
        writeOptionList.add(BlobWriteOption.doesNotExist());
      } else {
        // We do not merge this check with the getExpectFileToNotExist() branch above
        // because we don't want to always make the storage.get() RPC call.
        Blob blob = client.get(path.getBucket(), path.getObject());
        if (blob == null) {
          writeOptionList.add(BlobWriteOption.doesNotExist());
        } else {
          writeOptionList.add(BlobWriteOption.generationMatch(blob.getGeneration()));
        }
      }
      // Open a WriteChannel from the storage service. Opening one starts the resumable upload
      // session with a blocking request, so it is done in the background and the returned channel
      // waits for it on its first write or on close (see GcsWritableByteChannel).
      BlobWriteOption[] writeOptionArray = writeOptionList.toArray(new BlobWriteOption[0]);
      Integer uploadBufferSizeBytes =
          options.getUploadBufferSizeBytes() != null
              ? options.getUploadBufferSizeBytes()
              : this.uploadBufferSizeBytes;
      int chunkSize =
          uploadBufferSizeBytes != null ? uploadBufferSizeBytes : DEFAULT_UPLOAD_CHUNK_SIZE_BYTES;
      Future<WriteChannel> pendingWriter =
          UPLOAD_SESSION_EXECUTOR.submit(
              () -> {
                try {
                  WriteChannel writer = client.writer(blobInfo, writeOptionArray);
                  writer.setChunkSize(chunkSize);
                  serviceCallMetric.call("ok");
                  return writer;
                } catch (StorageException e) {
                  serviceCallMetric.call(e.getCode());
                  throw e;
                }
              });

      // Return the bridge wrapper
      return wrapInCounting(
          new GcsWritableByteChannel(pendingWriter, path, chunkSize), path.getBucket(), container);

    } catch (StorageException e) {
      serviceCallMetric.call(e.getCode());
      throw translateStorageException(path, e);
    }
  }
}
