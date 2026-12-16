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

import com.google.common.base.MoreObjects;
import com.google.common.collect.Iterables;
import java.io.Serializable;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A map from {@code K} to {@code T} that supports getting or creating values associated with a key
 * in a thread-safe manner.
 */
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class MetricsMap<K, T> implements Serializable {

  /** Interface for creating instances to populate the {@link MetricsMap}. */
  public interface Factory<K, T> extends Serializable {
    /**
     * Create an instance of {@code T} to use with the given {@code key}.
     *
     * <p>It must be safe to call this from multiple threads.
     */
    T createInstance(K key);
  }

  private final Factory<K, T> factory;
  private final ConcurrentMap<K, T> metrics = new ConcurrentHashMap<>();
  // MetricsMap is append-only (no remove/clear); track emptiness with a single volatile boolean to
  // avoid ConcurrentHashMap.sumCount() on empty maps during per-bundle monitoring collection.
  private volatile boolean nonEmpty = false;
  // Lazily rebuilt interleaved [k0, v0, k1, v1, ...] snapshot of the append-only metrics map to
  // avoid ConcurrentHashMap.forEach Traverser allocation and bucket scans on every bundle.
  private transient volatile Object @Nullable [] entrySnapshot;

  public MetricsMap(Factory<K, T> factory) {
    this.factory = factory;
  }

  /** Get or create the value associated with the given key. */
  public T get(K key) {
    T metric = metrics.get(key);
    if (metric == null) {
      T candidate = factory.createInstance(key);
      synchronized (this) {
        metric = MoreObjects.firstNonNull(metrics.putIfAbsent(key, candidate), candidate);
        entrySnapshot = null;
        nonEmpty = true;
      }
    }
    return metric;
  }

  Object[] snapshot() {
    Object[] snap = entrySnapshot;
    if (snap == null) {
      synchronized (this) {
        snap = entrySnapshot;
        if (snap == null) {
          snap = new Object[metrics.size() * 2];
          int i = 0;
          for (Map.Entry<K, T> entry : metrics.entrySet()) {
            snap[i++] = entry.getKey();
            snap[i++] = entry.getValue();
          }
          entrySnapshot = snap;
        }
      }
    }
    return snap;
  }

  /** Get the value associated with the given key, if it exists. */
  public @Nullable T tryGet(K key) {
    return metrics.get(key);
  }

  /** Return an iterable over the entries in the current {@link MetricsMap}. */
  public Iterable<Map.Entry<K, T>> entries() {
    return Iterables.unmodifiableIterable(metrics.entrySet());
  }

  /** Return an iterable over the values in the current {@link MetricsMap}. */
  public Iterable<T> values() {
    return Iterables.unmodifiableIterable(metrics.values());
  }

  /** Returns whether this {@link MetricsMap} has no entries. */
  public boolean isEmpty() {
    return !nonEmpty;
  }

  /** Operates on each value in the metric map. * */
  @SuppressWarnings("unchecked")
  public void forEachValue(Consumer<T> c) {
    if (!nonEmpty) {
      return;
    }
    Object[] snap = snapshot();
    for (int i = 1; i < snap.length; i += 2) {
      c.accept((T) snap[i]);
    }
  }

  /** Operates on each entry in the metric map. * */
  @SuppressWarnings("unchecked")
  public void forEach(BiConsumer<K, T> c) {
    if (!nonEmpty) {
      return;
    }
    Object[] snap = snapshot();
    for (int i = 0; i < snap.length; i += 2) {
      c.accept((K) snap[i], (T) snap[i + 1]);
    }
  }

  @Override
  public boolean equals(@Nullable Object object) {
    if (object instanceof MetricsMap) {
      MetricsMap<?, ?> metricsMap = (MetricsMap<?, ?>) object;
      return Objects.equals(metrics, metricsMap.metrics);
    }

    return false;
  }

  @Override
  public int hashCode() {
    return metrics.hashCode();
  }
}
