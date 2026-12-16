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
package org.apache.beam.runners.core.metrics;

import static com.google.common.base.Preconditions.checkNotNull;
import static org.apache.beam.runners.core.metrics.MonitoringInfoConstants.TypeUrns.BOUNDED_TRIE_TYPE;
import static org.apache.beam.runners.core.metrics.MonitoringInfoConstants.TypeUrns.DISTRIBUTION_INT64_TYPE;
import static org.apache.beam.runners.core.metrics.MonitoringInfoConstants.TypeUrns.HISTOGRAM_TYPE;
import static org.apache.beam.runners.core.metrics.MonitoringInfoConstants.TypeUrns.LATEST_INT64_TYPE;
import static org.apache.beam.runners.core.metrics.MonitoringInfoConstants.TypeUrns.SET_STRING_TYPE;
import static org.apache.beam.runners.core.metrics.MonitoringInfoConstants.TypeUrns.SUM_INT64_TYPE;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.decodeBoundedTrie;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.decodeInt64Counter;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.decodeInt64Distribution;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.decodeInt64Gauge;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.decodeInt64Histogram;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.decodeStringSet;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.encodeBoundedTrie;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.encodeInt64Counter;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.encodeInt64Distribution;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.encodeInt64Gauge;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.encodeInt64Histogram;
import static org.apache.beam.runners.core.metrics.MonitoringInfoEncodings.encodeStringSet;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import org.apache.beam.model.pipeline.v1.MetricsApi.MonitoringInfo;
import org.apache.beam.runners.core.metrics.MetricUpdates.MetricUpdate;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Histogram;
import org.apache.beam.sdk.metrics.MetricKey;
import org.apache.beam.sdk.metrics.MetricName;
import org.apache.beam.sdk.metrics.MetricsContainer;
import org.apache.beam.sdk.util.HistogramData;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Holds the metrics for a single step and uses metric cells that allow extracting the cumulative
 * value. Generally, this implementation should be used for a specific unit of commitment (bundle)
 * that wishes to report the values since the start of the bundle (e.g., for committed metrics).
 *
 * <p>This class is thread-safe. It is intended to be used with 1 (or more) threads are updating
 * metrics and at-most 1 thread is extracting updates by calling {@link #getUpdates} and {@link
 * #commitUpdates}. Outside of this it is still safe. Although races in the update extraction may
 * cause updates that don't actually have any changes, it will never lose an update.
 *
 * <p>For consistency, all threads that update metrics should finish before getting the final
 * cumulative values/updates.
 */
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class MetricsContainerImpl implements Serializable, MetricsContainer {
  private static final Logger LOG = LoggerFactory.getLogger(MetricsContainerImpl.class);

  protected final @Nullable String stepName;

  private final boolean isProcessWide;

  private static final int BIT_COUNTERS = 1;
  private static final int BIT_DISTRIBUTIONS = 1 << 1;
  private static final int BIT_GAUGES = 1 << 2;
  private static final int BIT_STRING_SETS = 1 << 3;
  private static final int BIT_BOUNDED_TRIES = 1 << 4;
  private static final int BIT_HISTOGRAMS = 1 << 5;
  private static final Object NO_SHORT_ID = new Object();

  private static final class ShortIdCache {
    final Object[] snap;
    final ShortIdMap shortIdMap;
    final @Nullable Object[] ids;

    ShortIdCache(Object[] snap, ShortIdMap shortIdMap) {
      this.snap = snap;
      this.shortIdMap = shortIdMap;
      this.ids = new Object[snap.length >>> 1];
    }
  }

  private MetricsMap<MetricName, CounterCell> counters = new MetricsMap<>(CounterCell::new);

  private MetricsMap<MetricName, DistributionCell> distributions =
      new MetricsMap<>(DistributionCell::new);

  private MetricsMap<MetricName, GaugeCell> gauges = new MetricsMap<>(GaugeCell::new);

  private MetricsMap<MetricName, StringSetCell> stringSets = new MetricsMap<>(StringSetCell::new);

  private MetricsMap<KV<MetricName, HistogramData.BucketType>, HistogramCell> histograms =
      new MetricsMap<>(HistogramCell::new);

  private MetricsMap<MetricName, BoundedTrieCell> boundedTries =
      new MetricsMap<>(BoundedTrieCell::new);

  // Monotonically growing bitmask of MetricsMaps that may be non-empty (all 6 maps are
  // append-only). Lets populateMonitoringData/reset/commitUpdates skip 6 separate MetricsMap
  // pointer chases and volatile reads with a single volatile read on this object.
  private volatile int nonEmptyMask = 0;

  private transient volatile @Nullable ShortIdCache counterShortIdCache;
  private transient volatile @Nullable ShortIdCache distributionShortIdCache;

  private synchronized void markNonEmpty(int bits) {
    nonEmptyMask |= bits;
  }

  private MetricsContainerImpl(@Nullable String stepName, boolean isProcessWide) {
    this.stepName = stepName;
    this.isProcessWide = isProcessWide;
  }

  /**
   * Create a new {@link MetricsContainerImpl} associated with the given {@code stepName}. If
   * stepName is null, this MetricsContainer is not bound to a step.
   */
  public MetricsContainerImpl(@Nullable String stepName) {
    this(stepName, false);
  }

  /**
   * Create a new {@link MetricsContainerImpl} associated with the entire process. Used for
   * collecting processWide metrics for HarnessMonitoringInfoRequest/Response.
   */
  public static MetricsContainerImpl createProcessWideContainer() {
    return new MetricsContainerImpl(null, true);
  }

  @edu.umd.cs.findbugs.annotations.SuppressFBWarnings(
      justification = "No bug",
      value = "SE_BAD_FIELD")
  private Map<MetricName, Optional<String>> shortIdsByMetricName = new ConcurrentHashMap<>();

  /** Reset the metrics. */
  public void reset() {
    if (this.isProcessWide) {
      throw new RuntimeException("Process Wide metric containers must not be reset");
    }
    int mask = nonEmptyMask;
    if (mask == 0) {
      return;
    }
    if ((mask & BIT_COUNTERS) != 0) {
      Object[] snap = counters.snapshot();
      for (int i = 1; i < snap.length; i += 2) {
        ((CounterCell) snap[i]).reset();
      }
    }
    if ((mask & BIT_DISTRIBUTIONS) != 0) {
      Object[] snap = distributions.snapshot();
      for (int i = 1; i < snap.length; i += 2) {
        ((DistributionCell) snap[i]).reset();
      }
    }
    if ((mask & BIT_GAUGES) != 0) {
      Object[] snap = gauges.snapshot();
      for (int i = 1; i < snap.length; i += 2) {
        ((GaugeCell) snap[i]).reset();
      }
    }
    if ((mask & BIT_HISTOGRAMS) != 0 && !histograms.isEmpty()) {
      Object[] snap = histograms.snapshot();
      for (int i = 1; i < snap.length; i += 2) {
        ((HistogramCell) snap[i]).reset();
      }
    }
    if ((mask & BIT_STRING_SETS) != 0) {
      Object[] snap = stringSets.snapshot();
      for (int i = 1; i < snap.length; i += 2) {
        ((StringSetCell) snap[i]).reset();
      }
    }
    if ((mask & BIT_BOUNDED_TRIES) != 0) {
      Object[] snap = boundedTries.snapshot();
      for (int i = 1; i < snap.length; i += 2) {
        ((BoundedTrieCell) snap[i]).reset();
      }
    }
  }

  /**
   * Return a {@code CounterCell} named {@code metricName}. If it doesn't exist, create a {@code
   * Metric} with the specified name.
   */
  @Override
  public CounterCell getCounter(MetricName metricName) {
    CounterCell cell = counters.get(metricName);
    if ((nonEmptyMask & BIT_COUNTERS) == 0) {
      markNonEmpty(BIT_COUNTERS);
    }
    return cell;
  }

  /**
   * Return a {@code CounterCell} named {@code metricName}. If it doesn't exist, return {@code
   * null}.
   */
  public @Nullable CounterCell tryGetCounter(MetricName metricName) {
    return counters.tryGet(metricName);
  }

  /**
   * Return a {@code DistributionCell} named {@code metricName}. If it doesn't exist, create a
   * {@code Metric} with the specified name.
   */
  @Override
  public DistributionCell getDistribution(MetricName metricName) {
    DistributionCell cell = distributions.get(metricName);
    if ((nonEmptyMask & BIT_DISTRIBUTIONS) == 0) {
      markNonEmpty(BIT_DISTRIBUTIONS);
    }
    return cell;
  }

  /**
   * Return a {@code DistributionCell} named {@code metricName}. If it doesn't exist, return {@code
   * null}.
   */
  public @Nullable DistributionCell tryGetDistribution(MetricName metricName) {
    return distributions.tryGet(metricName);
  }

  /**
   * Return a {@code HistogramCell} named {@code metricName}. If it doesn't exist, create a {@code
   * Metric} with the specified name.
   */
  @Override
  public HistogramCell getHistogram(MetricName metricName, HistogramData.BucketType bucketType) {
    HistogramCell cell = histograms.get(KV.of(metricName, bucketType));
    if ((nonEmptyMask & BIT_HISTOGRAMS) == 0) {
      markNonEmpty(BIT_HISTOGRAMS);
    }
    return cell;
  }

  /**
   * Return a {@code HistogramCell} named {@code metricName}. If it doesn't exist, return {@code
   * null}.
   */
  public @Nullable HistogramCell tryGetHistogram(
      MetricName metricName, HistogramData.BucketType bucketType) {
    return histograms.tryGet(KV.of(metricName, bucketType));
  }

  /**
   * Return a {@code GaugeCell} named {@code metricName}. If it doesn't exist, create a {@code
   * Metric} with the specified name.
   */
  @Override
  public GaugeCell getGauge(MetricName metricName) {
    GaugeCell cell = gauges.get(metricName);
    if ((nonEmptyMask & BIT_GAUGES) == 0) {
      markNonEmpty(BIT_GAUGES);
    }
    return cell;
  }

  /**
   * Return a {@code GaugeCell} named {@code metricName}. If it doesn't exist, return {@code null}.
   */
  public @Nullable GaugeCell tryGetGauge(MetricName metricName) {
    return gauges.tryGet(metricName);
  }

  /**
   * Return a {@code StringSetCell} named {@code metricName}. If it doesn't exist, create a {@code
   * Metric} with the specified name.
   */
  @Override
  public StringSetCell getStringSet(MetricName metricName) {
    StringSetCell cell = stringSets.get(metricName);
    if ((nonEmptyMask & BIT_STRING_SETS) == 0) {
      markNonEmpty(BIT_STRING_SETS);
    }
    return cell;
  }

  /**
   * Return a {@code StringSetCell} named {@code metricName}. If it doesn't exist, return {@code
   * null}.
   */
  public @Nullable StringSetCell tryGetStringSet(MetricName metricName) {
    return stringSets.tryGet(metricName);
  }

  /**
   * Return a {@code BoundedTrieCell} named {@code metricName}. If it doesn't exist, create a {@code
   * Metric} with the specified name.
   */
  @Override
  public BoundedTrieCell getBoundedTrie(MetricName metricName) {
    BoundedTrieCell cell = boundedTries.get(metricName);
    if ((nonEmptyMask & BIT_BOUNDED_TRIES) == 0) {
      markNonEmpty(BIT_BOUNDED_TRIES);
    }
    return cell;
  }

  /**
   * Return a {@code BoundedTrieCell} named {@code metricName}. If it doesn't exist, return {@code
   * null}.
   */
  public @Nullable BoundedTrieCell tryGetBoundedTrie(MetricName metricName) {
    return boundedTries.tryGet(metricName);
  }

  public MetricsMap<KV<MetricName, HistogramData.BucketType>, HistogramCell> getHistogram() {
    // Callers may insert directly into the returned map, so conservatively mark the bit now.
    if ((nonEmptyMask & BIT_HISTOGRAMS) == 0) {
      markNonEmpty(BIT_HISTOGRAMS);
    }
    return histograms;
  }

  private <UpdateT, CellT extends MetricCell<UpdateT>>
      ImmutableList<MetricUpdate<UpdateT>> extractUpdates(MetricsMap<MetricName, CellT> cells) {
    ImmutableList.Builder<MetricUpdate<UpdateT>> updates = ImmutableList.builder();
    cells.forEach(
        (key, value) -> {
          if (value.getDirty().beforeCommit()) {
            updates.add(
                MetricUpdate.create(MetricKey.create(stepName, key), value.getCumulative()));
          }
        });
    return updates.build();
  }

  // Needs a separate update since its constructor is different
  private <UpdateT, CellT extends MetricCell<UpdateT>>
      ImmutableList<MetricUpdate<UpdateT>> extractHistogramUpdates(
          MetricsMap<KV<MetricName, HistogramData.BucketType>, CellT> cells) {
    ImmutableList.Builder<MetricUpdate<UpdateT>> updates = ImmutableList.builder();
    cells.forEach(
        (key, value) -> {
          if (value.getDirty().beforeCommit()) {
            updates.add(
                MetricUpdate.create(
                    MetricKey.create(stepName, key.getKey()), value.getCumulative()));
          }
        });
    return updates.build();
  }

  /**
   * Return the cumulative values for any metrics that have changed since the last time updates were
   * committed.
   */
  public MetricUpdates getUpdates() {
    return MetricUpdates.create(
        extractUpdates(counters),
        extractUpdates(distributions),
        extractUpdates(gauges),
        extractUpdates(stringSets),
        extractUpdates(boundedTries),
        extractHistogramUpdates(histograms));
  }

  /**
   * @return The MonitoringInfo metadata from the metric.
   */
  private @Nullable SimpleMonitoringInfoBuilder metricToMonitoringMetadata(
      MetricKey metricKey, String typeUrn, String userUrn) {
    SimpleMonitoringInfoBuilder builder = new SimpleMonitoringInfoBuilder(true);
    builder.setType(typeUrn);

    MetricName metricName = metricKey.metricName();
    if (metricName instanceof MonitoringInfoMetricName) {
      MonitoringInfoMetricName monitoringInfoName = (MonitoringInfoMetricName) metricName;
      // Represents a specific MonitoringInfo for a specific URN.
      builder.setUrn(monitoringInfoName.getUrn());
      for (Entry<String, String> e : monitoringInfoName.getLabels().entrySet()) {
        builder.setLabel(e.getKey(), e.getValue());
      }
    } else { // Represents a user counter.
      // Drop if the stepname is not set. All user counters must be
      // defined for a PTransform. They must be defined on a container bound to a step.
      if (this.stepName == null) {
        return null;
      }

      builder
          .setUrn(userUrn)
          .setLabel(MonitoringInfoConstants.Labels.NAMESPACE, metricKey.metricName().getNamespace())
          .setLabel(MonitoringInfoConstants.Labels.NAME, metricKey.metricName().getName())
          .setLabel(MonitoringInfoConstants.Labels.PTRANSFORM, metricKey.stepName());
    }

    // Add any metricKey labels to the monitoringInfoLabels.
    if (!metricName.getLabels().isEmpty()) {
      builder.setLabels(metricName.getLabels());
    }
    return builder;
  }

  /**
   * @param metricUpdate
   * @return The MonitoringInfo generated from the histogram metricUpdate.
   */
  private @Nullable MonitoringInfo histogramUpdateToMonitoringInfo(
      MetricUpdate<HistogramData> metricUpdate) {
    SimpleMonitoringInfoBuilder builder = histogramToMonitoringMetadata(metricUpdate.getKey());
    if (builder == null) {
      return null;
    }
    builder.setInt64HistogramValue(metricUpdate.getUpdate());
    return builder.build();
  }

  /**
   * @return The MonitoringInfo metadata from the counter metric.
   */
  private @Nullable SimpleMonitoringInfoBuilder counterToMonitoringMetadata(MetricKey metricKey) {
    return metricToMonitoringMetadata(
        metricKey,
        MonitoringInfoConstants.TypeUrns.SUM_INT64_TYPE,
        MonitoringInfoConstants.Urns.USER_SUM_INT64);
  }

  /**
   * @return The MonitoringInfo generated from the counter metricUpdate.
   */
  private @Nullable MonitoringInfo counterUpdateToMonitoringInfo(MetricUpdate<Long> metricUpdate) {
    SimpleMonitoringInfoBuilder builder = counterToMonitoringMetadata(metricUpdate.getKey());
    if (builder == null) {
      return null;
    }
    builder.setInt64SumValue(metricUpdate.getUpdate());
    return builder.build();
  }

  /**
   * @return The MonitoringInfo metadata from the distribution metric.
   */
  private @Nullable SimpleMonitoringInfoBuilder distributionToMonitoringMetadata(
      MetricKey metricKey) {
    return metricToMonitoringMetadata(
        metricKey,
        MonitoringInfoConstants.TypeUrns.DISTRIBUTION_INT64_TYPE,
        MonitoringInfoConstants.Urns.USER_DISTRIBUTION_INT64);
  }

  /**
   * @param metricUpdate
   * @return The MonitoringInfo generated from the distribution metricUpdate.
   */
  private @Nullable MonitoringInfo distributionUpdateToMonitoringInfo(
      MetricUpdate<DistributionData> metricUpdate) {
    SimpleMonitoringInfoBuilder builder = distributionToMonitoringMetadata(metricUpdate.getKey());
    if (builder == null) {
      return null;
    }
    builder.setInt64DistributionValue(metricUpdate.getUpdate());
    return builder.build();
  }

  /**
   * @return The MonitoringInfo metadata from the gauge metric.
   */
  private @Nullable SimpleMonitoringInfoBuilder gaugeToMonitoringMetadata(MetricKey metricKey) {
    return metricToMonitoringMetadata(
        metricKey,
        MonitoringInfoConstants.TypeUrns.LATEST_INT64_TYPE,
        MonitoringInfoConstants.Urns.USER_LATEST_INT64);
  }

  /**
   * @param metricUpdate
   * @return The MonitoringInfo generated from the distribution metricUpdate.
   */
  private @Nullable MonitoringInfo gaugeUpdateToMonitoringInfo(
      MetricUpdate<GaugeData> metricUpdate) {
    SimpleMonitoringInfoBuilder builder = gaugeToMonitoringMetadata(metricUpdate.getKey());
    if (builder == null) {
      return null;
    }
    builder.setInt64LatestValue(metricUpdate.getUpdate());
    return builder.build();
  }

  /**
   * @return The MonitoringInfo metadata from the string set metric.
   */
  private @Nullable SimpleMonitoringInfoBuilder stringSetToMonitoringMetadata(MetricKey metricKey) {
    return metricToMonitoringMetadata(
        metricKey,
        MonitoringInfoConstants.TypeUrns.SET_STRING_TYPE,
        MonitoringInfoConstants.Urns.USER_SET_STRING);
  }

  /**
   * @return The MonitoringInfo metadata from the string set metric.
   */
  private @Nullable SimpleMonitoringInfoBuilder boundedTrieToMonitoringMetadata(
      MetricKey metricKey) {
    return metricToMonitoringMetadata(
        metricKey,
        MonitoringInfoConstants.TypeUrns.BOUNDED_TRIE_TYPE,
        MonitoringInfoConstants.Urns.USER_BOUNDED_TRIE);
  }

  /**
   * @return The MonitoringInfo metadata from the histogram metric.
   */
  private @Nullable SimpleMonitoringInfoBuilder histogramToMonitoringMetadata(MetricKey metricKey) {
    return metricToMonitoringMetadata(
        metricKey,
        MonitoringInfoConstants.TypeUrns.HISTOGRAM_TYPE,
        MonitoringInfoConstants.Urns.USER_HISTOGRAM);
  }

  /**
   * @param metricUpdate
   * @return The MonitoringInfo generated from the string set metricUpdate.
   */
  private @Nullable MonitoringInfo stringSetUpdateToMonitoringInfo(
      MetricUpdate<StringSetData> metricUpdate) {
    SimpleMonitoringInfoBuilder builder = stringSetToMonitoringMetadata(metricUpdate.getKey());
    if (builder == null) {
      return null;
    }
    builder.setStringSetValue(metricUpdate.getUpdate());
    return builder.build();
  }

  /**
   * @param metricUpdate
   * @return The MonitoringInfo generated from the string set metricUpdate.
   */
  private @Nullable MonitoringInfo boundedTrieUpdateToMonitoringInfo(
      MetricUpdate<BoundedTrieData> metricUpdate) {
    SimpleMonitoringInfoBuilder builder = boundedTrieToMonitoringMetadata(metricUpdate.getKey());
    if (builder == null) {
      return null;
    }
    builder.setBoundedTrieValue(metricUpdate.getUpdate());
    return builder.build();
  }

  /** Return the cumulative values for any metrics in this container as MonitoringInfos. */
  @Override
  public Iterable<MonitoringInfo> getMonitoringInfos() {
    // Extract user metrics and store as MonitoringInfos.
    List<MonitoringInfo> monitoringInfos = new ArrayList<>();
    MetricUpdates metricUpdates = this.getUpdates();

    for (MetricUpdate<Long> metricUpdate : metricUpdates.counterUpdates()) {
      MonitoringInfo mi = counterUpdateToMonitoringInfo(metricUpdate);
      if (mi != null) {
        monitoringInfos.add(mi);
      }
    }

    for (MetricUpdate<DistributionData> metricUpdate : metricUpdates.distributionUpdates()) {
      MonitoringInfo mi = distributionUpdateToMonitoringInfo(metricUpdate);
      if (mi != null) {
        monitoringInfos.add(mi);
      }
    }

    for (MetricUpdate<GaugeData> metricUpdate : metricUpdates.gaugeUpdates()) {
      MonitoringInfo mi = gaugeUpdateToMonitoringInfo(metricUpdate);
      if (mi != null) {
        monitoringInfos.add(mi);
      }
    }

    for (MetricUpdate<StringSetData> metricUpdate : metricUpdates.stringSetUpdates()) {
      MonitoringInfo mi = stringSetUpdateToMonitoringInfo(metricUpdate);
      if (mi != null) {
        monitoringInfos.add(mi);
      }
    }
    for (MetricUpdate<BoundedTrieData> metricUpdate : metricUpdates.boundedTrieUpdates()) {
      MonitoringInfo mi = boundedTrieUpdateToMonitoringInfo(metricUpdate);
      if (mi != null) {
        monitoringInfos.add(mi);
      }
    }

    for (MetricUpdate<HistogramData> metricUpdate : metricUpdates.histogramsUpdates()) {
      MonitoringInfo mi = histogramUpdateToMonitoringInfo(metricUpdate);
      if (mi != null) {
        monitoringInfos.add(mi);
      }
    }

    return monitoringInfos;
  }

  public Map<String, ByteString> getMonitoringData(ShortIdMap shortIds) {
    if (nonEmptyMask == 0) {
      return ImmutableMap.of();
    }
    Map<String, ByteString> out = new java.util.HashMap<>();
    populateMonitoringData(shortIds, out);
    return ImmutableMap.copyOf(out);
  }

  public void populateMonitoringData(ShortIdMap shortIds, Map<String, ByteString> out) {
    int mask = nonEmptyMask;
    if (mask == 0) {
      return;
    }
    if ((mask & BIT_COUNTERS) != 0) {
      Object[] snap = counters.snapshot();
      ShortIdCache cache = counterShortIdCache;
      if (cache == null || cache.snap != snap || cache.shortIdMap != shortIds) {
        cache = new ShortIdCache(snap, shortIds);
        counterShortIdCache = cache;
      }
      @Nullable Object[] ids = cache.ids;
      for (int i = 0, idx = 0; i < snap.length; i += 2, idx++) {
        CounterCell counterCell = (CounterCell) snap[i + 1];
        if (counterCell.getDirty().beforeCommit()) {
          Object cached = ids[idx];
          if (cached == null) {
            String resolved =
                getShortId((MetricName) snap[i], this::counterToMonitoringMetadata, shortIds);
            cached = resolved != null ? resolved : NO_SHORT_ID;
            ids[idx] = cached;
          }
          if (cached != NO_SHORT_ID) {
            out.put((String) cached, encodeInt64Counter(counterCell.getCumulative()));
          }
        }
      }
    }
    if ((mask & BIT_DISTRIBUTIONS) != 0) {
      Object[] snap = distributions.snapshot();
      ShortIdCache cache = distributionShortIdCache;
      if (cache == null || cache.snap != snap || cache.shortIdMap != shortIds) {
        cache = new ShortIdCache(snap, shortIds);
        distributionShortIdCache = cache;
      }
      @Nullable Object[] ids = cache.ids;
      for (int i = 0, idx = 0; i < snap.length; i += 2, idx++) {
        DistributionCell distributionCell = (DistributionCell) snap[i + 1];
        if (distributionCell.getDirty().beforeCommit()) {
          Object cached = ids[idx];
          if (cached == null) {
            String resolved =
                getShortId((MetricName) snap[i], this::distributionToMonitoringMetadata, shortIds);
            cached = resolved != null ? resolved : NO_SHORT_ID;
            ids[idx] = cached;
          }
          if (cached != NO_SHORT_ID) {
            out.put((String) cached, encodeInt64Distribution(distributionCell.getCumulative()));
          }
        }
      }
    }
    if ((mask & BIT_GAUGES) != 0) {
      Object[] snap = gauges.snapshot();
      for (int i = 0; i < snap.length; i += 2) {
        GaugeCell gaugeCell = (GaugeCell) snap[i + 1];
        if (gaugeCell.getDirty().beforeCommit()) {
          String shortId =
              getShortId((MetricName) snap[i], this::gaugeToMonitoringMetadata, shortIds);
          if (shortId != null) {
            out.put(shortId, encodeInt64Gauge(gaugeCell.getCumulative()));
          }
        }
      }
    }
    if ((mask & BIT_STRING_SETS) != 0) {
      Object[] snap = stringSets.snapshot();
      for (int i = 0; i < snap.length; i += 2) {
        StringSetCell stringSetCell = (StringSetCell) snap[i + 1];
        if (stringSetCell.getDirty().beforeCommit()) {
          String shortId =
              getShortId((MetricName) snap[i], this::stringSetToMonitoringMetadata, shortIds);
          if (shortId != null) {
            out.put(shortId, encodeStringSet(stringSetCell.getCumulative()));
          }
        }
      }
    }
    if ((mask & BIT_BOUNDED_TRIES) != 0) {
      Object[] snap = boundedTries.snapshot();
      for (int i = 0; i < snap.length; i += 2) {
        BoundedTrieCell boundedTrieCell = (BoundedTrieCell) snap[i + 1];
        if (boundedTrieCell.getDirty().beforeCommit()) {
          String shortId =
              getShortId((MetricName) snap[i], this::boundedTrieToMonitoringMetadata, shortIds);
          if (shortId != null) {
            out.put(shortId, encodeBoundedTrie(boundedTrieCell.getCumulative()));
          }
        }
      }
    }
    if ((mask & BIT_HISTOGRAMS) != 0 && !histograms.isEmpty()) {
      Object[] snap = histograms.snapshot();
      for (int i = 0; i < snap.length; i += 2) {
        HistogramCell histogramCell = (HistogramCell) snap[i + 1];
        if (histogramCell.getDirty().beforeCommit()) {
          @SuppressWarnings("unchecked")
          KV<MetricName, HistogramData.BucketType> key =
              (KV<MetricName, HistogramData.BucketType>) snap[i];
          String shortId = getShortId(key.getKey(), this::histogramToMonitoringMetadata, shortIds);
          if (shortId != null) {
            out.put(shortId, encodeInt64Histogram(histogramCell.getCumulative()));
          }
        }
      }
    }
  }

  private String getShortId(
      MetricName metricName,
      Function<MetricKey, SimpleMonitoringInfoBuilder> toInfo,
      ShortIdMap shortIds) {
    Optional<String> shortId = shortIdsByMetricName.get(metricName);
    if (shortId == null) {
      SimpleMonitoringInfoBuilder monitoringInfoBuilder =
          toInfo.apply(MetricKey.create(stepName, metricName));
      if (monitoringInfoBuilder == null) {
        shortId = Optional.empty();
      } else {
        MonitoringInfo monitoringInfo = monitoringInfoBuilder.build();
        if (monitoringInfo == null) {
          shortId = Optional.empty();
        } else {
          shortId = Optional.of(shortIds.getOrCreateShortId(monitoringInfo));
        }
      }
      shortIdsByMetricName.put(metricName, shortId);
    }
    return shortId.orElse(null);
  }

  /**
   * Mark all of the updates that were retrieved with the latest call to {@link #getUpdates()} as
   * committed.
   */
  public void commitUpdates() {
    int mask = nonEmptyMask;
    if (mask == 0) {
      return;
    }
    if ((mask & BIT_COUNTERS) != 0) {
      counters.forEachValue(counter -> counter.getDirty().afterCommit());
    }
    if ((mask & BIT_DISTRIBUTIONS) != 0) {
      distributions.forEachValue(distribution -> distribution.getDirty().afterCommit());
    }
    if ((mask & BIT_GAUGES) != 0) {
      gauges.forEachValue(gauge -> gauge.getDirty().afterCommit());
    }
    if ((mask & BIT_STRING_SETS) != 0) {
      stringSets.forEachValue(sSets -> sSets.getDirty().afterCommit());
    }
    if ((mask & BIT_BOUNDED_TRIES) != 0) {
      boundedTries.forEachValue(bTrie -> bTrie.getDirty().afterCommit());
    }
    if ((mask & BIT_HISTOGRAMS) != 0) {
      histograms.forEachValue(histogram -> histogram.getDirty().afterCommit());
    }
  }

  private <UpdateT, CellT extends MetricCell<UpdateT>>
      ImmutableList<MetricUpdate<UpdateT>> extractCumulatives(MetricsMap<MetricName, CellT> cells) {
    ImmutableList.Builder<MetricUpdate<UpdateT>> updates = ImmutableList.builder();
    cells.forEach(
        (key, value) -> {
          UpdateT update = checkNotNull(value.getCumulative());
          updates.add(MetricUpdate.create(MetricKey.create(stepName, key), update));
        });
    return updates.build();
  }

  private <UpdateT, CellT extends MetricCell<UpdateT>>
      ImmutableList<MetricUpdate<UpdateT>> extractHistogramCumulatives(
          MetricsMap<KV<MetricName, HistogramData.BucketType>, CellT> cells) {
    ImmutableList.Builder<MetricUpdate<UpdateT>> updates = ImmutableList.builder();
    cells.forEach(
        (key, value) -> {
          UpdateT update = checkNotNull(value.getCumulative());
          updates.add(MetricUpdate.create(MetricKey.create(stepName, key.getKey()), update));
        });
    return updates.build();
  }

  /**
   * Return the {@link MetricUpdates} representing the cumulative values of all metrics in this
   * container.
   */
  public MetricUpdates getCumulative() {
    return MetricUpdates.create(
        extractCumulatives(counters),
        extractCumulatives(distributions),
        extractCumulatives(gauges),
        extractCumulatives(stringSets),
        extractCumulatives(boundedTries),
        extractHistogramCumulatives(histograms));
  }

  /** Update values of this {@link MetricsContainerImpl} by merging the value of another cell. */
  public void update(MetricsContainerImpl other) {
    int otherMask = other.nonEmptyMask;
    if (otherMask == 0) {
      return;
    }
    if ((otherMask & BIT_COUNTERS) != 0) {
      updateCounters(counters, other.counters);
    }
    if ((otherMask & BIT_DISTRIBUTIONS) != 0) {
      updateDistributions(distributions, other.distributions);
    }
    if ((otherMask & BIT_GAUGES) != 0) {
      updateGauges(gauges, other.gauges);
    }
    if ((otherMask & BIT_HISTOGRAMS) != 0) {
      updateHistograms(histograms, other.histograms);
    }
    if ((otherMask & BIT_STRING_SETS) != 0) {
      updateStringSets(stringSets, other.stringSets);
    }
    if ((otherMask & BIT_BOUNDED_TRIES) != 0) {
      updateBoundedTrie(boundedTries, other.boundedTries);
    }
    if ((nonEmptyMask & otherMask) != otherMask) {
      markNonEmpty(otherMask);
    }
  }

  private void updateForSumInt64Type(MonitoringInfo monitoringInfo) {
    MetricName metricName = MonitoringInfoMetricName.of(monitoringInfo);
    CounterCell counter = getCounter(metricName);
    counter.inc(decodeInt64Counter(monitoringInfo.getPayload()));
  }

  private void updateForDistributionInt64Type(MonitoringInfo monitoringInfo) {
    MetricName metricName = MonitoringInfoMetricName.of(monitoringInfo);
    Distribution distribution = getDistribution(metricName);
    DistributionData data = decodeInt64Distribution(monitoringInfo.getPayload());
    distribution.update(data.sum(), data.count(), data.min(), data.max());
  }

  private void updateForLatestInt64Type(MonitoringInfo monitoringInfo) {
    MetricName metricName = MonitoringInfoMetricName.of(monitoringInfo);
    GaugeCell gauge = getGauge(metricName);
    gauge.update(decodeInt64Gauge(monitoringInfo.getPayload()));
  }

  private void updateForStringSetType(MonitoringInfo monitoringInfo) {
    MetricName metricName = MonitoringInfoMetricName.of(monitoringInfo);
    StringSetCell stringSet = getStringSet(metricName);
    stringSet.update(decodeStringSet(monitoringInfo.getPayload()));
  }

  private void updateForBoundedTrieType(MonitoringInfo monitoringInfo) {
    MetricName metricName = MonitoringInfoMetricName.of(monitoringInfo);
    BoundedTrieCell boundedTrie = getBoundedTrie(metricName);
    boundedTrie.update(decodeBoundedTrie(monitoringInfo.getPayload()));
  }

  private void updateForHistogramInt64(MonitoringInfo monitoringInfo) {
    MetricName metricName = MonitoringInfoMetricName.of(monitoringInfo);
    HistogramData.BucketType buckets = HistogramData.ExponentialBuckets.of(1, 17);
    Histogram histogram = getHistogram(metricName, buckets);
    HistogramData data = decodeInt64Histogram(monitoringInfo.getPayload());
    histogram.update(data);
  }

  /** Update values of this {@link MetricsContainerImpl} by reading from {@code monitoringInfos}. */
  public void update(Iterable<MonitoringInfo> monitoringInfos) {
    for (MonitoringInfo monitoringInfo : monitoringInfos) {
      if (monitoringInfo.getPayload().isEmpty()) {
        return;
      }

      switch (monitoringInfo.getType()) {
        case SUM_INT64_TYPE:
          updateForSumInt64Type(monitoringInfo);
          break;

        case DISTRIBUTION_INT64_TYPE:
          updateForDistributionInt64Type(monitoringInfo);
          break;

        case LATEST_INT64_TYPE:
          updateForLatestInt64Type(monitoringInfo);
          break;

        case SET_STRING_TYPE:
          updateForStringSetType(monitoringInfo);
          break;

        case BOUNDED_TRIE_TYPE:
          updateForBoundedTrieType(monitoringInfo);
          break;

        case HISTOGRAM_TYPE:
          updateForHistogramInt64(monitoringInfo); // use type, and not urn info
          break;
        default:
          LOG.warn("Unsupported metric type {}", monitoringInfo.getType());
      }
    }
  }

  private void updateCounters(
      MetricsMap<MetricName, CounterCell> current, MetricsMap<MetricName, CounterCell> updates) {
    updates.forEach((key, value) -> current.get(key).inc(value.getCumulative()));
  }

  private void updateDistributions(
      MetricsMap<MetricName, DistributionCell> current,
      MetricsMap<MetricName, DistributionCell> updates) {
    updates.forEach((key, value) -> current.get(key).update(value.getCumulative()));
  }

  private void updateGauges(
      MetricsMap<MetricName, GaugeCell> current, MetricsMap<MetricName, GaugeCell> updates) {
    updates.forEach((key, value) -> current.get(key).update(value.getCumulative()));
  }

  private void updateHistograms(
      MetricsMap<KV<MetricName, HistogramData.BucketType>, HistogramCell> current,
      MetricsMap<KV<MetricName, HistogramData.BucketType>, HistogramCell> updates) {
    updates.forEach((key, value) -> current.get(key).update(value));
  }

  private void updateStringSets(
      MetricsMap<MetricName, StringSetCell> current,
      MetricsMap<MetricName, StringSetCell> updates) {
    updates.forEach((key, value) -> current.get(key).update(value.getCumulative()));
  }

  private void updateBoundedTrie(
      MetricsMap<MetricName, BoundedTrieCell> current,
      MetricsMap<MetricName, BoundedTrieCell> updates) {
    updates.forEach((key, value) -> current.get(key).update(value.getCumulative()));
  }

  @Override
  public boolean equals(@Nullable Object object) {
    if (object instanceof MetricsContainerImpl) {
      MetricsContainerImpl metricsContainerImpl = (MetricsContainerImpl) object;
      return Objects.equals(stepName, metricsContainerImpl.stepName)
          && Objects.equals(counters, metricsContainerImpl.counters)
          && Objects.equals(distributions, metricsContainerImpl.distributions)
          && Objects.equals(gauges, metricsContainerImpl.gauges)
          && Objects.equals(stringSets, metricsContainerImpl.stringSets)
          && Objects.equals(boundedTries, metricsContainerImpl.boundedTries)
          && Objects.equals(histograms, metricsContainerImpl.histograms);
    }
    return false;
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        stepName, counters, distributions, gauges, stringSets, boundedTries, histograms);
  }

  /**
   * Match a MetricName with a given metric filter. If the metric filter is null, the method always
   * returns true. TODO(BEAM-10986) Consider making this use the MetricNameFilter and related
   * classes.
   */
  @VisibleForTesting
  static boolean matchMetric(MetricName metricName, @Nullable Set<String> allowedMetricUrns) {
    if (allowedMetricUrns == null) {
      return true;
    }
    if (metricName instanceof MonitoringInfoMetricName) {
      return allowedMetricUrns.contains(((MonitoringInfoMetricName) metricName).getUrn());
    }
    return false;
  }

  /** Return a string representing the cumulative values of all metrics in this container. */
  public String getCumulativeString(@Nullable Set<String> allowedMetricUrns) {
    StringBuilder message = new StringBuilder();
    for (Map.Entry<MetricName, CounterCell> cell : counters.entries()) {
      if (!matchMetric(cell.getKey(), allowedMetricUrns)) {
        continue;
      }
      message.append(cell.getKey().toString());
      message.append(" = ");
      message.append(cell.getValue().getCumulative());
      message.append("\n");
    }
    for (Map.Entry<MetricName, DistributionCell> cell : distributions.entries()) {
      if (!matchMetric(cell.getKey(), allowedMetricUrns)) {
        continue;
      }
      message.append(cell.getKey().toString());
      message.append(" = ");
      DistributionData data = cell.getValue().getCumulative();
      message.append(
          String.format(
              "{sum: %d, count: %d, min: %d, max: %d}",
              data.sum(), data.count(), data.min(), data.max()));
      message.append("\n");
    }
    for (Map.Entry<MetricName, GaugeCell> cell : gauges.entries()) {
      if (!matchMetric(cell.getKey(), allowedMetricUrns)) {
        continue;
      }
      message.append(cell.getKey().toString());
      message.append(" = ");
      GaugeData data = cell.getValue().getCumulative();
      message.append(String.format("{timestamp: %s, value: %d}", data.timestamp(), data.value()));
      message.append("\n");
    }
    for (Map.Entry<KV<MetricName, HistogramData.BucketType>, HistogramCell> cell :
        histograms.entries()) {
      if (!matchMetric(cell.getKey().getKey(), allowedMetricUrns)) {
        continue;
      }
      message.append(cell.getKey().getKey().toString());
      message.append(" = ");
      HistogramData data = cell.getValue().getCumulative();
      if (data.getTotalCount() > 0) {
        message.append(
            String.format(
                "{count: %d, p50: %f, p90: %f, p99: %f}",
                data.getTotalCount(), data.p50(), data.p90(), data.p99()));
      } else {
        message.append("{count: 0}");
      }
      message.append("\n");
    }
    for (Map.Entry<MetricName, StringSetCell> cell : stringSets.entries()) {
      if (!matchMetric(cell.getKey(), allowedMetricUrns)) {
        continue;
      }
      message.append(cell.getKey().toString());
      message.append(" = ");
      StringSetData data = cell.getValue().getCumulative();
      message.append(data.stringSet().toString());
      message.append("\n");
    }
    for (Map.Entry<MetricName, BoundedTrieCell> cell : boundedTries.entries()) {
      if (!matchMetric(cell.getKey(), allowedMetricUrns)) {
        continue;
      }
      message.append(cell.getKey().toString());
      message.append(" = ");
      BoundedTrieData data = cell.getValue().getCumulative();
      message.append(data.toString());
      message.append("\n");
    }
    return message.toString();
  }

  /**
   * Returns a MetricContainer with the delta values between two MetricsContainers. The purpose of
   * this function is to print the changes made to the metrics within a window of time. The
   * difference between the counter and histogram bucket counters are calculated between curr and
   * prev. The most recent value are used for gauges. Distribution metrics are dropped (As there is
   * a meaningful way to calculate the delta). Returns curr if prev is null.
   */
  public static MetricsContainerImpl deltaContainer(
      @Nullable MetricsContainerImpl prev, MetricsContainerImpl curr) {
    if (prev == null) {
      return curr;
    }
    MetricsContainerImpl deltaContainer = new MetricsContainerImpl(curr.stepName);
    for (Map.Entry<MetricName, CounterCell> cell : curr.counters.entries()) {
      Long prevValue = prev.getCounter(cell.getKey()).getCumulative();
      Long currValue = cell.getValue().getCumulative();
      deltaContainer.getCounter(cell.getKey()).inc(currValue - prevValue);
    }
    for (Map.Entry<MetricName, GaugeCell> cell : curr.gauges.entries()) {
      // Simply take the most recent value for gauge, no need to count deltas.
      deltaContainer.getGauge(cell.getKey()).update(cell.getValue().getCumulative());
    }
    for (Map.Entry<KV<MetricName, HistogramData.BucketType>, HistogramCell> cell :
        curr.histograms.entries()) {
      HistogramData.BucketType bt = cell.getKey().getValue();
      HistogramData prevValue = prev.getHistogram(cell.getKey().getKey(), bt).getCumulative();
      HistogramData currValue = cell.getValue().getCumulative();
      HistogramCell deltaValueCell = deltaContainer.getHistogram(cell.getKey().getKey(), bt);
      deltaValueCell.incBottomBucketCount(
          currValue.getBottomBucketCount() - prevValue.getBottomBucketCount());
      for (int i = 0; i < bt.getNumBuckets(); i++) {
        Long bucketCountDelta = currValue.getCount(i) - prevValue.getCount(i);
        deltaValueCell.incBucketCount(i, bucketCountDelta);
      }
      deltaValueCell.incTopBucketCount(
          currValue.getTopBucketCount() - prevValue.getTopBucketCount());
    }

    for (Map.Entry<MetricName, StringSetCell> cell : curr.stringSets.entries()) {
      // Simply take the most recent value for stringSets, no need to count deltas.
      deltaContainer.getStringSet(cell.getKey()).update(cell.getValue().getCumulative());
    }
    for (Map.Entry<MetricName, BoundedTrieCell> cell : curr.boundedTries.entries()) {
      // Simply take the most recent value for boundedTries, no need to count deltas.
      deltaContainer.getBoundedTrie(cell.getKey()).update(cell.getValue().getCumulative());
    }
    return deltaContainer;
  }
}
