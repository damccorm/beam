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
package org.apache.beam.fn.harness.state;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.beam.fn.harness.Cache;
import org.apache.beam.fn.harness.Caches;
import org.apache.beam.fn.harness.PTransformRunnerFactory;
import org.apache.beam.model.fnexecution.v1.BeamFnApi;
import org.apache.beam.model.fnexecution.v1.BeamFnApi.ProcessBundleRequest.CacheToken;
import org.apache.beam.model.fnexecution.v1.BeamFnApi.StateKey;
import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.runners.core.SideInputReader;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.VoidCoder;
import org.apache.beam.sdk.function.ThrowingRunnable;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.state.BagState;
import org.apache.beam.sdk.state.CombiningState;
import org.apache.beam.sdk.state.GroupingState;
import org.apache.beam.sdk.state.MapState;
import org.apache.beam.sdk.state.MultimapState;
import org.apache.beam.sdk.state.OrderedListState;
import org.apache.beam.sdk.state.ReadableState;
import org.apache.beam.sdk.state.ReadableStates;
import org.apache.beam.sdk.state.SetState;
import org.apache.beam.sdk.state.StateBinder;
import org.apache.beam.sdk.state.StateContext;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.state.WatermarkHoldState;
import org.apache.beam.sdk.transforms.Combine.CombineFn;
import org.apache.beam.sdk.transforms.CombineWithContext.CombineFnWithContext;
import org.apache.beam.sdk.transforms.Materializations;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.TimestampCombiner;
import org.apache.beam.sdk.transforms.windowing.WindowMappingFn;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.sdk.util.CombineFnUtil;
import org.apache.beam.sdk.util.Weighted;
import org.apache.beam.sdk.util.common.ElementByteSizeObservableIterable;
import org.apache.beam.sdk.util.common.ElementByteSizeObservableIterator;
import org.apache.beam.sdk.util.construction.BeamUrns;
import org.apache.beam.sdk.util.construction.PCollectionViewTranslation;
import org.apache.beam.sdk.util.construction.RehydratedComponents;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.sdk.values.TimestampedValue.TimestampedValueCoder;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.beam.sdk.values.WindowingStrategy;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;

/** Provides access to side inputs and state via a {@link BeamFnStateClient}. */
@SuppressWarnings({
  "rawtypes", // TODO(https://github.com/apache/beam/issues/20447)
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class FnApiStateAccessor<K> implements SideInputReader, StateBinder {

  public interface MutatingStateContext<K, W> {
    K getCurrentKey();

    W getCurrentWindow();
  }

  /**
   * A factory that takes all the immutable parameters to create a {@link FnApiStateAccessor}.
   * Later, once in a particular mutable context, it can create a {@link FnApiStateAccessor}
   * connected to a given mutating context.
   */
  public static class Factory<K> {
    private final PipelineOptions pipelineOptions;
    private final BeamFnStateClient beamFnStateClient;
    private final String ptransformId;
    private final Set<String> runnerCapabilities;
    private final Supplier<String> processBundleInstructionId;
    private final Supplier<List<CacheToken>> cacheTokens;
    private final Supplier<Cache<?, ?>> bundleCache;
    private final Cache<?, ?> processWideCache;
    private final Map<TupleTag<?>, SideInputSpec> sideInputSpecMap;
    private final Coder<K> keyCoder;
    private final Coder<BoundedWindow> windowCoder;

    public Factory(
        PipelineOptions pipelineOptions,
        Set<String> runnerCapabilities,
        String ptransformId,
        Supplier<String> processBundleInstructionId,
        Supplier<List<CacheToken>> cacheTokens,
        Supplier<Cache<?, ?>> bundleCache,
        Cache<?, ?> processWideCache,
        Map<TupleTag<?>, SideInputSpec> sideInputSpecMap,
        BeamFnStateClient beamFnStateClient,
        Coder<K> keyCoder,
        Coder<BoundedWindow> windowCoder) {
      this.pipelineOptions = pipelineOptions;
      this.runnerCapabilities = runnerCapabilities;
      this.ptransformId = ptransformId;
      this.processBundleInstructionId = processBundleInstructionId;
      this.cacheTokens = cacheTokens;
      this.bundleCache = bundleCache;
      this.processWideCache = processWideCache;
      this.sideInputSpecMap = sideInputSpecMap;
      this.beamFnStateClient = beamFnStateClient;
      this.keyCoder = keyCoder;
      this.windowCoder = windowCoder;
    }

    public static <K> Factory<K> factoryForPTransformContext(
        PTransformRunnerFactory.Context context) throws IOException {

      RehydratedComponents rehydratedComponents =
          RehydratedComponents.forComponents(context.getComponents())
              .withPipeline(Pipeline.create());
      RunnerApi.ParDoPayload parDoPayload =
          RunnerApi.ParDoPayload.parseFrom(context.getPTransform().getSpec().getPayload());

      @SuppressWarnings("rawtypes") // passed to FnApiStateAccessor which uses rawtypes
      ImmutableMap.Builder<TupleTag<?>, SideInputSpec> tagToSideInputSpecMapBuilder =
          ImmutableMap.builder();
      for (Map.Entry<String, RunnerApi.SideInput> entry :
          parDoPayload.getSideInputsMap().entrySet()) {
        String sideInputTag = entry.getKey();
        RunnerApi.SideInput sideInput = entry.getValue();
        RunnerApi.PCollection sideInputPCollection =
            context
                .getComponents()
                .getPcollectionsMap()
                .get(context.getPTransform().getInputsOrThrow(sideInputTag));
        WindowingStrategy<?, ?> sideInputWindowingStrategy =
            rehydratedComponents.getWindowingStrategy(
                sideInputPCollection.getWindowingStrategyId());
        tagToSideInputSpecMapBuilder.put(
            new TupleTag<>(entry.getKey()),
            SideInputSpec.create(
                sideInput.getAccessPattern().getUrn(),
                rehydratedComponents.getCoder(sideInputPCollection.getCoderId()),
                (Coder<BoundedWindow>) sideInputWindowingStrategy.getWindowFn().windowCoder(),
                PCollectionViewTranslation.viewFnFromProto(entry.getValue().getViewFn()),
                (WindowMappingFn<BoundedWindow>)
                    PCollectionViewTranslation.windowMappingFnFromProto(
                        entry.getValue().getWindowMappingFn())));
      }
      @SuppressWarnings("rawtypes") // passed to FnApiStateAccessor which uses rawtypes
      Map<TupleTag<?>, SideInputSpec> tagToSideInputSpecMap = tagToSideInputSpecMapBuilder.build();

      Coder<K> keyCoder;
      String mainInputTag =
          Iterables.getOnlyElement(
              Sets.difference(
                  context.getPTransform().getInputsMap().keySet(),
                  parDoPayload.getSideInputsMap().keySet()));
      RunnerApi.PCollection mainInput =
          context
              .getComponents()
              .getPcollectionsMap()
              .get(context.getPTransform().getInputsOrThrow(mainInputTag));
      Coder<?> maybeWindowedValueInputCoder = rehydratedComponents.getCoder(mainInput.getCoderId());
      Coder<?> inputCoder;
      if (maybeWindowedValueInputCoder instanceof WindowedValues.WindowedValueCoder) {
        inputCoder =
            ((WindowedValues.WindowedValueCoder<?>) maybeWindowedValueInputCoder).getValueCoder();
      } else {
        inputCoder = maybeWindowedValueInputCoder;
      }
      if (inputCoder instanceof KvCoder) {
        keyCoder = ((KvCoder<K, ?>) inputCoder).getKeyCoder();
      } else {
        keyCoder = null;
      }

      // can get window coder generically
      WindowingStrategy<?, ?> windowingStrategy =
          rehydratedComponents.getWindowingStrategy(mainInput.getWindowingStrategyId());
      Coder<BoundedWindow> windowCoder =
          (Coder<BoundedWindow>) windowingStrategy.getWindowFn().windowCoder();

      return new Factory<>(
          context.getPipelineOptions(),
          context.getRunnerCapabilities(),
          context.getPTransformId(),
          context.getProcessBundleInstructionIdSupplier(),
          context.getCacheTokensSupplier(),
          context.getBundleCacheSupplier(),
          context.getProcessWideCache(),
          tagToSideInputSpecMap,
          context.getBeamFnStateClient(),
          keyCoder,
          windowCoder);
    }

    public FnApiStateAccessor<K> create() {
      return new FnApiStateAccessor<>(
          pipelineOptions,
          runnerCapabilities,
          ptransformId,
          processBundleInstructionId,
          cacheTokens,
          bundleCache,
          processWideCache,
          sideInputSpecMap,
          beamFnStateClient,
          keyCoder,
          windowCoder);
    }
  }

  private final PipelineOptions pipelineOptions;
  private final Set<String> runnerCapabilities;
  private final Map<StateKey, Object> stateKeyObjectCache;
  private final Map<TupleTag<?>, SideInputSpec> sideInputSpecMap;
  private final BeamFnStateClient beamFnStateClient;
  private final String ptransformId;
  private final Supplier<String> processBundleInstructionId;
  private final Supplier<List<BeamFnApi.ProcessBundleRequest.CacheToken>> cacheTokens;
  private final Supplier<Cache<?, ?>> bundleCache;
  private final Cache<?, ?> processWideCache;
  private final Collection<ThrowingRunnable> stateFinalizers;
  private final Coder<K> keyCoder;
  private final Coder<BoundedWindow> windowCoder;
  private final MemoizedEncodedSupplier.EncodingBuffer encodingBuffer;

  private static final byte USER_STATE_KIND_BAG = 0;
  private static final byte USER_STATE_KIND_MULTIMAP = 1;
  private static final byte USER_STATE_KIND_ORDERED_LIST = 2;
  private static final int LAST_USER_STATE_CACHE_SIZE = 8;

  private @Nullable Supplier<BoundedWindow> currentWindowSupplier;
  private @Nullable MemoizedEncodedSupplier<K> encodedCurrentKeySupplier;
  private @Nullable MemoizedEncodedSupplier<BoundedWindow> encodedCurrentWindowSupplier;

  // L1 single-(key, window) cache of bound user-state objects within the current bundle, avoiding
  // per-element StateKey protobuf allocation, HashMap.computeIfAbsent, and Function allocation for
  // stateful DoFns processing multiple elements/states on the same key and window.
  private @Nullable ByteString lastUserStateKey;
  private @Nullable ByteString lastUserStateWindow;
  private final String[] lastUserStateIds = new String[LAST_USER_STATE_CACHE_SIZE];
  private final byte[] lastUserStateKinds = new byte[LAST_USER_STATE_CACHE_SIZE];
  private final Object[] lastUserStateObjects = new Object[LAST_USER_STATE_CACHE_SIZE];
  private int lastUserStateCount;

  public FnApiStateAccessor(
      PipelineOptions pipelineOptions,
      Set<String> runnerCapabilities,
      String ptransformId,
      Supplier<String> processBundleInstructionId,
      Supplier<List<CacheToken>> cacheTokens,
      Supplier<Cache<?, ?>> bundleCache,
      Cache<?, ?> processWideCache,
      Map<TupleTag<?>, SideInputSpec> sideInputSpecMap,
      BeamFnStateClient beamFnStateClient,
      Coder<K> keyCoder,
      Coder<BoundedWindow> windowCoder) {
    this.pipelineOptions = pipelineOptions;
    this.runnerCapabilities = runnerCapabilities;
    this.stateKeyObjectCache = Maps.newHashMap();
    this.sideInputSpecMap = sideInputSpecMap;
    this.beamFnStateClient = beamFnStateClient;
    this.ptransformId = ptransformId;
    this.processBundleInstructionId = processBundleInstructionId;
    this.cacheTokens = cacheTokens;
    this.bundleCache = bundleCache;
    this.processWideCache = processWideCache;
    this.keyCoder = keyCoder;
    this.windowCoder = windowCoder;
    this.stateFinalizers = new ArrayList<>();
    this.encodingBuffer = new MemoizedEncodedSupplier.EncodingBuffer();
  }

  public void setKeyAndWindowContext(MutatingStateContext<K, BoundedWindow> keyAndWindowContext) {
    this.currentWindowSupplier = keyAndWindowContext::getCurrentWindow;
    this.encodedCurrentKeySupplier =
        MemoizedEncodedSupplier.forKey(
            keyAndWindowContext::getCurrentKey, keyCoder, encodingBuffer);

    this.encodedCurrentWindowSupplier =
        MemoizedEncodedSupplier.forWindow(currentWindowSupplier, windowCoder, encodingBuffer);
    clearLastUserStateCache();
  }

  private @Nullable Object lookupLastUserState(
      byte kind, String id, ByteString encodedKey, ByteString encodedWindow) {
    if (lastUserStateKey != null
        && encodedKey.equals(lastUserStateKey)
        && encodedWindow.equals(lastUserStateWindow)) {
      // Refresh references so subsequent lookups in the same element hit ByteString's `==` fast path
      this.lastUserStateKey = encodedKey;
      this.lastUserStateWindow = encodedWindow;
      for (int i = 0; i < lastUserStateCount; i++) {
        if (lastUserStateKinds[i] == kind && lastUserStateIds[i].equals(id)) {
          return lastUserStateObjects[i];
        }
      }
      return null;
    }
    if (lastUserStateCount > 0) {
      Arrays.fill(lastUserStateIds, 0, lastUserStateCount, null);
      Arrays.fill(lastUserStateObjects, 0, lastUserStateCount, null);
      lastUserStateCount = 0;
    }
    this.lastUserStateKey = encodedKey;
    this.lastUserStateWindow = encodedWindow;
    return null;
  }

  private void recordLastUserState(
      byte kind, String id, ByteString encodedKey, ByteString encodedWindow, Object state) {
    if (lastUserStateCount < LAST_USER_STATE_CACHE_SIZE
        && lastUserStateKey != null
        && encodedKey.equals(lastUserStateKey)
        && encodedWindow.equals(lastUserStateWindow)) {
      lastUserStateKinds[lastUserStateCount] = kind;
      lastUserStateIds[lastUserStateCount] = id;
      lastUserStateObjects[lastUserStateCount] = state;
      lastUserStateCount++;
    }
  }

  private void clearLastUserStateCache() {
    if (lastUserStateCount > 0) {
      Arrays.fill(lastUserStateIds, 0, lastUserStateCount, null);
      Arrays.fill(lastUserStateObjects, 0, lastUserStateCount, null);
      lastUserStateCount = 0;
    }
    lastUserStateKey = null;
    lastUserStateWindow = null;
  }

  @Override
  public <T> T get(PCollectionView<T> view, BoundedWindow window) {
    TupleTag<?> tag = view.getTagInternal();

    SideInputSpec sideInputSpec = sideInputSpecMap.get(tag);
    checkArgument(sideInputSpec != null, "Attempting to access unknown side input %s.", view);

    ByteStringOutputStream encodedWindowOut = new ByteStringOutputStream();
    try {
      sideInputSpec
          .getWindowCoder()
          .encode(sideInputSpec.getWindowMappingFn().getSideInputWindow(window), encodedWindowOut);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
    ByteString encodedWindow = encodedWindowOut.toByteString();
    // IDEA: If this StateKey shows up on caching profiles, create a custom object that is cheap to
    // weigh and compare similar to the other statekey types in this file.
    StateKey.Builder cacheKeyBuilder = StateKey.newBuilder();

    switch (sideInputSpec.getAccessPattern()) {
      case Materializations.ITERABLE_MATERIALIZATION_URN:
        cacheKeyBuilder
            .getIterableSideInputBuilder()
            .setTransformId(ptransformId)
            .setSideInputId(tag.getId())
            .setWindow(encodedWindow);
        break;

      case Materializations.MULTIMAP_MATERIALIZATION_URN:
        checkState(
            sideInputSpec.getCoder() instanceof KvCoder,
            "Expected %s but received %s.",
            KvCoder.class,
            sideInputSpec.getCoder().getClass());
        cacheKeyBuilder
            .getMultimapKeysSideInputBuilder()
            .setTransformId(ptransformId)
            .setSideInputId(tag.getId())
            .setWindow(encodedWindow);
        break;

      default:
        throw new IllegalStateException(
            String.format(
                "This SDK is only capable of dealing with %s materializations "
                    + "but was asked to handle %s for PCollectionView with tag %s.",
                ImmutableList.of(
                    Materializations.ITERABLE_MATERIALIZATION_URN,
                    Materializations.MULTIMAP_MATERIALIZATION_URN),
                sideInputSpec.getAccessPattern(),
                tag));
    }
    return (T)
        stateKeyObjectCache.computeIfAbsent(
            cacheKeyBuilder.build(),
            key -> {
              switch (sideInputSpec.getAccessPattern()) {
                case Materializations.ITERABLE_MATERIALIZATION_URN:
                  return sideInputSpec
                      .getViewFn()
                      .apply(
                          new IterableSideInput<>(
                              getCacheFor(key),
                              beamFnStateClient,
                              processBundleInstructionId.get(),
                              key,
                              sideInputSpec.getCoder()));
                case Materializations.MULTIMAP_MATERIALIZATION_URN:
                  return sideInputSpec
                      .getViewFn()
                      .apply(
                          new MultimapSideInput<>(
                              getCacheFor(key),
                              beamFnStateClient,
                              processBundleInstructionId.get(),
                              key,
                              ((KvCoder) sideInputSpec.getCoder()).getKeyCoder(),
                              ((KvCoder) sideInputSpec.getCoder()).getValueCoder(),
                              runnerCapabilities.contains(
                                  BeamUrns.getUrn(
                                      RunnerApi.StandardRunnerProtocols.Enum
                                          .MULTIMAP_KEYS_VALUES_SIDE_INPUT))));
                default:
                  throw new IllegalStateException(
                      String.format(
                          "This SDK is only capable of dealing with %s materializations "
                              + "but was asked to handle %s for PCollectionView with tag %s.",
                          ImmutableList.of(
                              Materializations.ITERABLE_MATERIALIZATION_URN,
                              Materializations.MULTIMAP_MATERIALIZATION_URN),
                          sideInputSpec.getAccessPattern(),
                          tag));
              }
            });
  }

  @Override
  public <T> boolean contains(PCollectionView<T> view) {
    return sideInputSpecMap.containsKey(view.getTagInternal());
  }

  @Override
  public boolean isEmpty() {
    return sideInputSpecMap.isEmpty();
  }

  @Override
  public <T> ValueState<T> bindValue(String id, StateSpec<ValueState<T>> spec, Coder<T> coder) {
    ByteString encodedWindow = encodedCurrentWindowSupplier.get();
    ByteString encodedKey = encodedCurrentKeySupplier.get();
    Object cached = lookupLastUserState(USER_STATE_KIND_BAG, id, encodedKey, encodedWindow);
    if (cached != null) {
      return (ValueState<T>) cached;
    }
    Object state =
        stateKeyObjectCache.computeIfAbsent(
            createBagUserStateKey(id, encodedKey, encodedWindow),
            new Function<StateKey, Object>() {
              @Override
              public Object apply(StateKey key) {
                CachingValueState<T> state =
                    new CachingValueState<>(newBagUserState(key, coder));
                stateFinalizers.add(state::flushAndClose);
                return state;
              }
            });
    recordLastUserState(USER_STATE_KIND_BAG, id, encodedKey, encodedWindow, state);
    return (ValueState<T>) state;
  }

  @Override
  public <T> BagState<T> bindBag(String id, StateSpec<BagState<T>> spec, Coder<T> elemCoder) {
    ByteString encodedWindow = encodedCurrentWindowSupplier.get();
    ByteString encodedKey = encodedCurrentKeySupplier.get();
    Object cached = lookupLastUserState(USER_STATE_KIND_BAG, id, encodedKey, encodedWindow);
    if (cached != null) {
      return (BagState<T>) cached;
    }
    Object state =
        stateKeyObjectCache.computeIfAbsent(
            createBagUserStateKey(id, encodedKey, encodedWindow),
            new Function<StateKey, Object>() {
              @Override
              public Object apply(StateKey key) {
                return new BagState<T>() {
                  private final BagUserState<T> impl = createBagUserState(key, elemCoder);

                  @Override
                  public void add(T value) {
                    impl.append(value);
                  }

                  @Override
                  public ReadableState<Boolean> isEmpty() {
                    return new ReadableState<Boolean>() {
                      @Override
                      public @Nullable Boolean read() {
                        return !impl.get().iterator().hasNext();
                      }

                      @Override
                      public ReadableState<Boolean> readLater() {
                        return this;
                      }
                    };
                  }

                  @Override
                  public Iterable<T> read() {
                    return observeIterable(impl.get(), elemCoder);
                  }

                  @Override
                  public BagState<T> readLater() {
                    impl.get().prefetch();
                    return this;
                  }

                  @Override
                  public void clear() {
                    impl.clear();
                  }
                };
              }
            });
    recordLastUserState(USER_STATE_KIND_BAG, id, encodedKey, encodedWindow, state);
    return (BagState<T>) state;
  }

  /**
   * Wraps an {@link Iterable} as an {@link ElementByteSizeObservableIterable} so that byte-size
   * observers are registered lazily during iteration instead of eagerly iterating and decoding the
   * underlying state.
   */
  private static <T> Iterable<T> observeIterable(Iterable<T> iterable, Coder<T> elemCoder) {
    return new ElementByteSizeObservableIterable<T, ElementByteSizeObservableIterator<T>>() {
      @Override
      protected ElementByteSizeObservableIterator<T> createIterator() {
        return new StateBackedIterable.WrappedObservingIterator<>(iterable.iterator(), elemCoder);
      }
    };
  }

  @Override
  public <T> SetState<T> bindSet(String id, StateSpec<SetState<T>> spec, Coder<T> elemCoder) {
    ByteString encodedWindow = encodedCurrentWindowSupplier.get();
    ByteString encodedKey = encodedCurrentKeySupplier.get();
    Object cached = lookupLastUserState(USER_STATE_KIND_MULTIMAP, id, encodedKey, encodedWindow);
    if (cached != null) {
      return (SetState<T>) cached;
    }
    Object state =
        stateKeyObjectCache.computeIfAbsent(
            createMultimapKeysUserStateKey(id, encodedKey, encodedWindow),
            new Function<StateKey, Object>() {
              @Override
              public Object apply(StateKey key) {
                return new SetState<T>() {
                  private final MultimapUserState<T, Void> impl =
                      createMultimapUserState(key, elemCoder, VoidCoder.of());

                  @Override
                  public void clear() {
                    impl.clear();
                  }

                  @Override
                  public ReadableState<Boolean> contains(T t) {
                    return new ReadableState<Boolean>() {
                      @Override
                      public Boolean read() {
                        return !Iterables.isEmpty(impl.get(t));
                      }

                      @Override
                      public ReadableState<Boolean> readLater() {
                        impl.get(t).prefetch();
                        return this;
                      }
                    };
                  }

                  @Override
                  public ReadableState<Boolean> addIfAbsent(T t) {
                    boolean isEmpty = Iterables.isEmpty(impl.get(t));
                    if (isEmpty) {
                      impl.put(t, null);
                    }
                    return ReadableStates.immediate(isEmpty);
                  }

                  @Override
                  public void remove(T t) {
                    impl.remove(t);
                  }

                  @Override
                  public void add(T value) {
                    impl.remove(value);
                    impl.put(value, null);
                  }

                  @Override
                  public ReadableState<Boolean> isEmpty() {
                    return new ReadableState<Boolean>() {
                      @Override
                      public Boolean read() {
                        return Iterables.isEmpty(impl.keys());
                      }

                      @Override
                      public ReadableState<Boolean> readLater() {
                        impl.keys().prefetch();
                        return this;
                      }
                    };
                  }

                  @Override
                  public Iterable<T> read() {
                    return observeIterable(impl.keys(), elemCoder);
                  }

                  @Override
                  public SetState<T> readLater() {
                    impl.keys().prefetch();
                    return this;
                  }
                };
              }
            });
    recordLastUserState(USER_STATE_KIND_MULTIMAP, id, encodedKey, encodedWindow, state);
    return (SetState<T>) state;
  }

  @Override
  public <KeyT, ValueT> MapState<KeyT, ValueT> bindMap(
      String id,
      StateSpec<MapState<KeyT, ValueT>> spec,
      Coder<KeyT> mapKeyCoder,
      Coder<ValueT> mapValueCoder) {
    ByteString encodedWindow = encodedCurrentWindowSupplier.get();
    ByteString encodedKey = encodedCurrentKeySupplier.get();
    Object cached = lookupLastUserState(USER_STATE_KIND_MULTIMAP, id, encodedKey, encodedWindow);
    if (cached != null) {
      return (MapState<KeyT, ValueT>) cached;
    }
    Object state =
        stateKeyObjectCache.computeIfAbsent(
            createMultimapKeysUserStateKey(id, encodedKey, encodedWindow),
            new Function<StateKey, Object>() {
              @Override
              public Object apply(StateKey key) {
                return new MapState<KeyT, ValueT>() {
                  private final MultimapUserState<KeyT, ValueT> impl =
                      createMultimapUserState(key, mapKeyCoder, mapValueCoder);

                  @Override
                  public void clear() {
                    impl.clear();
                  }

                  @Override
                  public void put(KeyT key, ValueT value) {
                    impl.remove(key);
                    impl.put(key, value);
                  }

                  @Override
                  public ReadableState<ValueT> computeIfAbsent(
                      KeyT key, Function<? super KeyT, ? extends ValueT> mappingFunction) {
                    Iterable<ValueT> values = impl.get(key);
                    if (Iterables.isEmpty(values)) {
                      impl.put(key, mappingFunction.apply(key));
                    }
                    return ReadableStates.immediate(Iterables.getOnlyElement(values, null));
                  }

                  @Override
                  public void remove(KeyT key) {
                    impl.remove(key);
                  }

                  @Override
                  public ReadableState<ValueT> get(KeyT key) {
                    return getOrDefault(key, null);
                  }

                  @Override
                  public ReadableState<ValueT> getOrDefault(
                      KeyT key, @Nullable ValueT defaultValue) {
                    return new ReadableState<ValueT>() {
                      @Override
                      public @Nullable ValueT read() {
                        Iterable<ValueT> values = impl.get(key);
                        return Iterables.getOnlyElement(values, defaultValue);
                      }

                      @Override
                      public ReadableState<ValueT> readLater() {
                        impl.get(key).prefetch();
                        return this;
                      }
                    };
                  }

                  @Override
                  public ReadableState<Iterable<KeyT>> keys() {
                    return new ReadableState<Iterable<KeyT>>() {
                      @Override
                      public Iterable<KeyT> read() {
                        return observeIterable(impl.keys(), mapKeyCoder);
                      }

                      @Override
                      public ReadableState<Iterable<KeyT>> readLater() {
                        impl.keys().prefetch();
                        return this;
                      }
                    };
                  }

                  @Override
                  public ReadableState<Iterable<ValueT>> values() {
                    return new ReadableState<Iterable<ValueT>>() {
                      @Override
                      public Iterable<ValueT> read() {
                        return observeIterable(
                            Iterables.transform(impl.keys(), key -> get(key).read()),
                            mapValueCoder);
                      }

                      @Override
                      public ReadableState<Iterable<ValueT>> readLater() {
                        entries().readLater();
                        return this;
                      }
                    };
                  }

                  @Override
                  public ReadableState<Iterable<Map.Entry<KeyT, ValueT>>> entries() {
                    return new ReadableState<Iterable<Map.Entry<KeyT, ValueT>>>() {
                      @Override
                      public Iterable<Map.Entry<KeyT, ValueT>> read() {
                        Iterable<KeyT> keys = impl.keys();
                        return Iterables.transform(
                            keys, key -> Maps.immutableEntry(key, get(key).read()));
                      }

                      @Override
                      public ReadableState<Iterable<Map.Entry<KeyT, ValueT>>> readLater() {
                        // Start prefetching the keys. We would need to block to start prefetching
                        // the values.
                        keys().readLater();
                        return this;
                      }
                    };
                  }

                  @Override
                  public ReadableState<Boolean> isEmpty() {
                    return new ReadableState<Boolean>() {
                      @Override
                      public Boolean read() {
                        return Iterables.isEmpty(impl.keys());
                      }

                      @Override
                      public ReadableState<Boolean> readLater() {
                        keys().readLater();
                        return this;
                      }
                    };
                  }
                };
              }
            });
    recordLastUserState(USER_STATE_KIND_MULTIMAP, id, encodedKey, encodedWindow, state);
    return (MapState<KeyT, ValueT>) state;
  }

  @Override
  public <KeyT, ValueT> MultimapState<KeyT, ValueT> bindMultimap(
      String id,
      StateSpec<MultimapState<KeyT, ValueT>> spec,
      Coder<KeyT> keyCoder,
      Coder<ValueT> valueCoder) {
    ByteString encodedWindow = encodedCurrentWindowSupplier.get();
    ByteString encodedKey = encodedCurrentKeySupplier.get();
    Object cached = lookupLastUserState(USER_STATE_KIND_MULTIMAP, id, encodedKey, encodedWindow);
    if (cached != null) {
      return (MultimapState<KeyT, ValueT>) cached;
    }
    Object state =
        stateKeyObjectCache.computeIfAbsent(
            createMultimapKeysUserStateKey(id, encodedKey, encodedWindow),
            new Function<StateKey, Object>() {
              @Override
              public Object apply(StateKey stateKey) {
                return new MultimapState<KeyT, ValueT>() {
                  private final MultimapUserState<KeyT, ValueT> impl =
                      createMultimapUserState(stateKey, keyCoder, valueCoder);

                  @Override
                  public void put(KeyT key, ValueT value) {
                    impl.put(key, value);
                  }

                  @Override
                  public ReadableState<Iterable<ValueT>> get(KeyT key) {
                    return new ReadableState<Iterable<ValueT>>() {
                      @Override
                      public Iterable<ValueT> read() {
                        return observeIterable(impl.get(key), valueCoder);
                      }

                      @Override
                      public ReadableState<Iterable<ValueT>> readLater() {
                        impl.get(key).prefetch();
                        return this;
                      }
                    };
                  }

                  @Override
                  public void remove(KeyT key) {
                    impl.remove(key);
                  }

                  @Override
                  public ReadableState<Iterable<KeyT>> keys() {
                    return new ReadableState<Iterable<KeyT>>() {
                      @Override
                      public Iterable<KeyT> read() {
                        return observeIterable(impl.keys(), keyCoder);
                      }

                      @Override
                      public ReadableState<Iterable<KeyT>> readLater() {
                        impl.keys().prefetch();
                        return this;
                      }
                    };
                  }

                  @Override
                  public ReadableState<Iterable<Map.Entry<KeyT, ValueT>>> entries() {
                    return new ReadableState<Iterable<Map.Entry<KeyT, ValueT>>>() {
                      @Override
                      public Iterable<Map.Entry<KeyT, ValueT>> read() {
                        return impl.entries();
                      }

                      @Override
                      public ReadableState<Iterable<Map.Entry<KeyT, ValueT>>> readLater() {
                        impl.entries().prefetch();
                        return this;
                      }
                    };
                  }

                  @Override
                  public ReadableState<Boolean> containsKey(KeyT key) {
                    return new ReadableState<Boolean>() {
                      @Override
                      public Boolean read() {
                        return !Iterables.isEmpty(impl.get(key));
                      }

                      @Override
                      public ReadableState<Boolean> readLater() {
                        impl.get(key).prefetch();
                        return this;
                      }
                    };
                  }

                  @Override
                  public ReadableState<Boolean> isEmpty() {
                    return new ReadableState<Boolean>() {
                      @Override
                      public Boolean read() {
                        return Iterables.isEmpty(impl.keys());
                      }

                      @Override
                      public ReadableState<Boolean> readLater() {
                        impl.keys().prefetch();
                        return this;
                      }
                    };
                  }

                  @Override
                  public void clear() {
                    impl.clear();
                  }
                };
              }
            });
    recordLastUserState(USER_STATE_KIND_MULTIMAP, id, encodedKey, encodedWindow, state);
    return (MultimapState<KeyT, ValueT>) state;
  }

  @Override
  public <T> OrderedListState<T> bindOrderedList(
      String id, StateSpec<OrderedListState<T>> spec, Coder<T> elemCoder) {
    ByteString encodedWindow = encodedCurrentWindowSupplier.get();
    ByteString encodedKey = encodedCurrentKeySupplier.get();
    Object cached =
        lookupLastUserState(USER_STATE_KIND_ORDERED_LIST, id, encodedKey, encodedWindow);
    if (cached != null) {
      return (OrderedListState<T>) cached;
    }
    Object state =
        stateKeyObjectCache.computeIfAbsent(
            createOrderedListUserStateKey(id, encodedKey, encodedWindow),
            new Function<StateKey, Object>() {
              @Override
              public Object apply(StateKey key) {
                return new OrderedListState<T>() {
                  private final OrderedListUserState<T> impl =
                      createOrderedListUserState(key, elemCoder);
                  private final TimestampedValueCoder<T> timestampedValueCoder =
                      TimestampedValueCoder.of(elemCoder);

                  @Override
                  public void clear() {
                    impl.clear();
                  }

                  @Override
                  public void add(TimestampedValue<T> value) {
                    impl.add(value);
                  }

                  @Override
                  public ReadableState<Boolean> isEmpty() {
                    return new ReadableState<Boolean>() {
                      @Override
                      public @Nullable Boolean read() {
                        return !impl.read().iterator().hasNext();
                      }

                      @Override
                      public ReadableState<Boolean> readLater() {
                        return this;
                      }
                    };
                  }

                  @Nullable
                  @Override
                  public Iterable<TimestampedValue<T>> read() {
                    return readRange(
                        Instant.ofEpochMilli(Long.MIN_VALUE), Instant.ofEpochMilli(Long.MAX_VALUE));
                  }

                  @Override
                  public GroupingState<TimestampedValue<T>, Iterable<TimestampedValue<T>>>
                      readLater() {
                    return this;
                  }

                  @Override
                  public Iterable<TimestampedValue<T>> readRange(
                      Instant minTimestamp, Instant limitTimestamp) {
                    return observeIterable(
                        impl.readRange(minTimestamp, limitTimestamp), timestampedValueCoder);
                  }

                  @Override
                  public void clearRange(Instant minTimestamp, Instant limitTimestamp) {
                    impl.clearRange(minTimestamp, limitTimestamp);
                  }

                  @Override
                  public OrderedListState<T> readRangeLater(
                      Instant minTimestamp, Instant limitTimestamp) {
                    return this;
                  }
                };
              }
            });
    recordLastUserState(USER_STATE_KIND_ORDERED_LIST, id, encodedKey, encodedWindow, state);
    return (OrderedListState<T>) state;
  }

  @Override
  public <ElementT, AccumT, ResultT> CombiningState<ElementT, AccumT, ResultT> bindCombining(
      String id,
      StateSpec<CombiningState<ElementT, AccumT, ResultT>> spec,
      Coder<AccumT> accumCoder,
      CombineFn<ElementT, AccumT, ResultT> combineFn) {
    ByteString encodedWindow = encodedCurrentWindowSupplier.get();
    ByteString encodedKey = encodedCurrentKeySupplier.get();
    Object cached = lookupLastUserState(USER_STATE_KIND_BAG, id, encodedKey, encodedWindow);
    if (cached != null) {
      return (CombiningState<ElementT, AccumT, ResultT>) cached;
    }
    Object state =
        stateKeyObjectCache.computeIfAbsent(
            createBagUserStateKey(id, encodedKey, encodedWindow),
            new Function<StateKey, Object>() {
              @Override
              public Object apply(StateKey key) {
                // TODO: Support squashing accumulators depending on whether we know of all
                // remote accumulators and local accumulators or just local accumulators.
                CachingCombiningState<ElementT, AccumT, ResultT> state =
                    new CachingCombiningState<>(newBagUserState(key, accumCoder), combineFn);
                stateFinalizers.add(state::flushAndClose);
                return state;
              }
            });
    recordLastUserState(USER_STATE_KIND_BAG, id, encodedKey, encodedWindow, state);
    return (CombiningState<ElementT, AccumT, ResultT>) state;
  }

  @Override
  public <ElementT, AccumT, ResultT>
      CombiningState<ElementT, AccumT, ResultT> bindCombiningWithContext(
          String id,
          StateSpec<CombiningState<ElementT, AccumT, ResultT>> spec,
          Coder<AccumT> accumCoder,
          CombineFnWithContext<ElementT, AccumT, ResultT> combineFn) {
    return (CombiningState<ElementT, AccumT, ResultT>)
        stateKeyObjectCache.computeIfAbsent(
            createBagUserStateKey(id),
            key ->
                bindCombining(
                    id,
                    spec,
                    accumCoder,
                    CombineFnUtil.bindContext(
                        combineFn,
                        new StateContext<BoundedWindow>() {
                          @Override
                          public PipelineOptions getPipelineOptions() {
                            return pipelineOptions;
                          }

                          @Override
                          public <T> T sideInput(PCollectionView<T> view) {
                            return get(view, currentWindowSupplier.get());
                          }

                          @Override
                          public BoundedWindow window() {
                            return currentWindowSupplier.get();
                          }
                        })));
  }

  /**
   * @deprecated The Fn API has no plans to implement WatermarkHoldState as of this writing and is
   *     waiting on resolution of BEAM-2535.
   */
  @Override
  @Deprecated
  public WatermarkHoldState bindWatermark(
      String id, StateSpec<WatermarkHoldState> spec, TimestampCombiner timestampCombiner) {
    throw new UnsupportedOperationException("WatermarkHoldState is unsupported by the Fn API.");
  }

  private static class UserStateCacheTokenKey implements Weighted {
    private final ByteString bytes;
    private final int hash;

    public UserStateCacheTokenKey(ByteString bytes) {
      this.bytes = bytes;
      this.hash = Objects.hash(UserStateCacheTokenKey.class, bytes);
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof UserStateCacheTokenKey)) {
        return false;
      }
      UserStateCacheTokenKey other = (UserStateCacheTokenKey) o;
      return hash == other.hash && bytes.equals(other.bytes);
    }

    @Override
    public int hashCode() {
      return hash;
    }

    @Override
    public long getWeight() {
      // 12 = 4 bytes for int + 8 for reference.
      // This doesn't account for backing memory of bytes but reducing
      // overhead of weighing is more important.
      return 12L + bytes.size();
    }
  }

  private Cache<?, ?> getCacheFor(StateKey stateKey) {
    switch (stateKey.getTypeCase()) {
      case BAG_USER_STATE:
        for (CacheToken token : cacheTokens.get()) {
          if (!token.hasUserState()) {
            continue;
          }
          return Caches.subCache(
              processWideCache,
              new UserStateCacheTokenKey(token.getToken()),
              new BagUserStateCacheKey(stateKey.getBagUserState()));
        }
        break;
      case MULTIMAP_KEYS_USER_STATE:
        for (CacheToken token : cacheTokens.get()) {
          if (!token.hasUserState()) {
            continue;
          }
          return Caches.subCache(
              processWideCache,
              new UserStateCacheTokenKey(token.getToken()),
              new MultimapKeysUserStateCacheKey(stateKey.getMultimapKeysUserState()));
        }
        break;
      case ORDERED_LIST_USER_STATE:
        for (CacheToken token : cacheTokens.get()) {
          if (!token.hasUserState()) {
            continue;
          }
          return Caches.subCache(
              processWideCache,
              new UserStateCacheTokenKey(token.getToken()),
              new OrderedListUserStateCacheKey(stateKey.getOrderedListUserState()));
        }
        break;
      case ITERABLE_SIDE_INPUT:
        for (CacheToken token : cacheTokens.get()) {
          if (!token.hasSideInput()) {
            continue;
          }
          if (stateKey
                  .getIterableSideInput()
                  .getTransformId()
                  .equals(token.getSideInput().getTransformId())
              && stateKey
                  .getIterableSideInput()
                  .getSideInputId()
                  .equals(token.getSideInput().getSideInputId())) {
            // IDEA: If cachetoken shows up on profiles, create a simpler type to weigh like
            // UserStateCacheTokenKey.
            return Caches.subCache(processWideCache, token, stateKey);
          }
        }
        break;
      case MULTIMAP_KEYS_SIDE_INPUT:
        for (CacheToken token : cacheTokens.get()) {
          if (!token.hasSideInput()) {
            continue;
          }
          if (stateKey
                  .getMultimapKeysSideInput()
                  .getTransformId()
                  .equals(token.getSideInput().getTransformId())
              && stateKey
                  .getMultimapKeysSideInput()
                  .getSideInputId()
                  .equals(token.getSideInput().getSideInputId())) {
            // IDEA: If cachetoken shows up on profiles, create a simpler type to weigh like
            // UserStateCacheTokenKey.
            return Caches.subCache(processWideCache, token, stateKey);
          }
        }
        break;
      default:
        throw new IllegalStateException(
            String.format("Unknown state key type requested %s.", stateKey));
    }
    // The default is to use the bundle cache.
    return Caches.subCache(bundleCache.get(), stateKey);
  }

  private <T> BagUserState<T> newBagUserState(StateKey stateKey, Coder<T> valueCoder) {
    return new BagUserState<>(
        getCacheFor(stateKey),
        beamFnStateClient,
        processBundleInstructionId.get(),
        stateKey,
        valueCoder);
  }

  private <T> BagUserState<T> createBagUserState(StateKey stateKey, Coder<T> valueCoder) {
    BagUserState<T> rval = newBagUserState(stateKey, valueCoder);
    stateFinalizers.add(rval::asyncClose);
    return rval;
  }

  /**
   * Single-element write-back cache over {@link BagUserState} for {@link ValueState}, avoiding
   * per-element {@code PrefetchableIterables.limit} wrapping and {@code ArrayList} reallocation.
   */
  private static final class CachingValueState<T> implements ValueState<T> {
    private final BagUserState<T> impl;
    private boolean loaded;
    private boolean present;
    private boolean dirty;
    private @Nullable T cachedValue;

    CachingValueState(BagUserState<T> impl) {
      this.impl = impl;
    }

    private void ensureLoaded() {
      impl.checkNotClosed();
      if (!loaded) {
        Iterator<T> iterator = impl.get().iterator();
        if (iterator.hasNext()) {
          cachedValue = iterator.next();
          present = true;
        } else {
          cachedValue = null;
          present = false;
        }
        loaded = true;
      }
    }

    @Override
    public void clear() {
      impl.checkNotClosed();
      loaded = true;
      present = false;
      cachedValue = null;
      dirty = true;
    }

    @Override
    public void write(T input) {
      impl.checkNotClosed();
      loaded = true;
      present = true;
      cachedValue = input;
      dirty = true;
    }

    @Override
    public @Nullable T read() {
      ensureLoaded();
      return present ? cachedValue : null;
    }

    @Override
    public ValueState<T> readLater() {
      impl.checkNotClosed();
      if (!loaded) {
        impl.get().prefetch();
      }
      return this;
    }

    void flushAndClose() throws Exception {
      if (dirty) {
        impl.clear();
        if (present) {
          impl.append(cachedValue);
        }
        dirty = false;
      }
      impl.asyncClose();
    }
  }

  /**
   * Single-accumulator write-back cache over {@link BagUserState} for {@link CombiningState},
   * avoiding per-element {@code PrefetchableIterables.limit} wrapping and {@code ArrayList}
   * reallocation on every {@link #add}, {@link #read}, and {@link #readLater}.
   */
  private static final class CachingCombiningState<ElementT, AccumT, ResultT>
      implements CombiningState<ElementT, AccumT, ResultT> {
    private final BagUserState<AccumT> impl;
    private final CombineFn<ElementT, AccumT, ResultT> combineFn;
    private boolean loaded;
    private boolean present;
    private boolean dirty;
    private boolean needsClear;
    private @Nullable AccumT cachedAccum;

    CachingCombiningState(
        BagUserState<AccumT> impl, CombineFn<ElementT, AccumT, ResultT> combineFn) {
      this.impl = impl;
      this.combineFn = combineFn;
    }

    private void ensureLoaded() {
      impl.checkNotClosed();
      if (!loaded) {
        Iterator<AccumT> iterator = impl.get().iterator();
        if (iterator.hasNext()) {
          cachedAccum = iterator.next();
          present = true;
        } else {
          cachedAccum = null;
          present = false;
        }
        loaded = true;
      }
    }

    @Override
    public AccumT getAccum() {
      ensureLoaded();
      return present ? cachedAccum : combineFn.createAccumulator();
    }

    @Override
    public void addAccum(AccumT accum) {
      ensureLoaded();
      // Only merge if there was a prior value.
      if (present) {
        AccumT merged = combineFn.mergeAccumulators(ImmutableList.of(cachedAccum, accum));
        cachedAccum = merged;
        // Since there was a prior value, we need to clear.
        needsClear = true;
      } else {
        cachedAccum = accum;
        present = true;
      }
      dirty = true;
    }

    @Override
    public AccumT mergeAccumulators(Iterable<AccumT> accumulators) {
      return combineFn.mergeAccumulators(accumulators);
    }

    @Override
    public CombiningState<ElementT, AccumT, ResultT> readLater() {
      impl.checkNotClosed();
      if (!loaded) {
        impl.get().prefetch();
      }
      return this;
    }

    @Override
    public ResultT read() {
      ensureLoaded();
      return present ? combineFn.extractOutput(cachedAccum) : combineFn.defaultValue();
    }

    @Override
    public void add(ElementT value) {
      ensureLoaded();
      AccumT base = present ? cachedAccum : combineFn.createAccumulator();
      AccumT newAccumulator = combineFn.addInput(base, value);
      cachedAccum = newAccumulator;
      present = true;
      dirty = true;
      needsClear = true;
    }

    @Override
    public ReadableState<Boolean> isEmpty() {
      return new ReadableState<Boolean>() {
        @Override
        public @Nullable Boolean read() {
          ensureLoaded();
          return !present;
        }

        @Override
        public ReadableState<Boolean> readLater() {
          impl.checkNotClosed();
          if (!loaded) {
            impl.get().prefetch();
          }
          return this;
        }
      };
    }

    @Override
    public void clear() {
      impl.checkNotClosed();
      loaded = true;
      present = false;
      cachedAccum = null;
      dirty = true;
      needsClear = true;
    }

    void flushAndClose() throws Exception {
      if (dirty) {
        if (needsClear) {
          impl.clear();
        }
        if (present) {
          impl.append(cachedAccum);
        }
        dirty = false;
      }
      impl.asyncClose();
    }
  }

  // Shared base for implementation of cache keys with the same
  // fields that also uses the subclass for hashing and equality.
  private abstract static class UserStateCacheKeyBase implements Weighted {
    private final String ptransformId;
    private final String stateId;
    private final ByteString window;
    private final ByteString key;
    private final int hash;

    protected UserStateCacheKeyBase(
        Class subclass, String ptransformId, String stateId, ByteString window, ByteString key) {
      this.ptransformId = ptransformId;
      this.stateId = stateId;
      this.window = window;
      this.key = key;
      this.hash = Objects.hash(subclass, ptransformId, stateId, window, key);
    }

    @Override
    public final boolean equals(Object o) {
      if (!(o instanceof UserStateCacheKeyBase)) {
        return false;
      }
      UserStateCacheKeyBase other = (UserStateCacheKeyBase) o;
      return hash == other.hash
          && this.getClass().equals(other.getClass())
          && ptransformId.equals(other.ptransformId)
          && stateId.equals(other.stateId)
          && window.equals(other.window)
          && key.equals(other.key);
    }

    @Override
    public final int hashCode() {
      return hash;
    }

    @Override
    public final long getWeight() {
      // 36 = 4 bytes for int + 8 * 4 references.
      // This doesn't account for backing memory of bytes but reducing
      // overhead of weighing is more important.
      return 36L + ptransformId.length() + stateId.length() + window.size() + key.size();
    }
  }

  private static final class BagUserStateCacheKey extends UserStateCacheKeyBase {
    public BagUserStateCacheKey(StateKey.BagUserState proto) {
      super(
          BagUserStateCacheKey.class,
          proto.getTransformId(),
          proto.getUserStateId(),
          proto.getWindow(),
          proto.getKey());
    }
  }

  private StateKey createBagUserStateKey(String stateId) {
    ByteString encodedWindow = encodedCurrentWindowSupplier.get();
    ByteString encodedKey = encodedCurrentKeySupplier.get();
    return createBagUserStateKey(stateId, encodedKey, encodedWindow);
  }

  private StateKey createBagUserStateKey(
      String stateId, ByteString encodedKey, ByteString encodedWindow) {
    StateKey.Builder builder = StateKey.newBuilder();
    builder
        .getBagUserStateBuilder()
        .setWindow(encodedWindow)
        .setKey(encodedKey)
        .setTransformId(ptransformId)
        .setUserStateId(stateId);
    return builder.build();
  }

  private <KeyT, ValueT> MultimapUserState<KeyT, ValueT> createMultimapUserState(
      StateKey stateKey, Coder<KeyT> keyCoder, Coder<ValueT> valueCoder) {
    MultimapUserState<KeyT, ValueT> rval =
        new MultimapUserState(
            getCacheFor(stateKey),
            beamFnStateClient,
            processBundleInstructionId.get(),
            stateKey,
            keyCoder,
            valueCoder);
    stateFinalizers.add(rval::asyncClose);
    return rval;
  }

  private static final class MultimapKeysUserStateCacheKey extends UserStateCacheKeyBase {
    public MultimapKeysUserStateCacheKey(StateKey.MultimapKeysUserState proto) {
      super(
          MultimapKeysUserStateCacheKey.class,
          proto.getTransformId(),
          proto.getUserStateId(),
          proto.getWindow(),
          proto.getKey());
    }
  }

  private StateKey createMultimapKeysUserStateKey(
      String stateId, ByteString encodedKey, ByteString encodedWindow) {
    StateKey.Builder builder = StateKey.newBuilder();
    builder
        .getMultimapKeysUserStateBuilder()
        .setWindow(encodedWindow)
        .setKey(encodedKey)
        .setTransformId(ptransformId)
        .setUserStateId(stateId);
    return builder.build();
  }

  private <T> OrderedListUserState<T> createOrderedListUserState(
      StateKey stateKey, Coder<T> valueCoder) {
    OrderedListUserState<T> rval =
        new OrderedListUserState<>(
            getCacheFor(stateKey),
            beamFnStateClient,
            processBundleInstructionId.get(),
            stateKey,
            valueCoder);
    stateFinalizers.add(rval::asyncClose);
    return rval;
  }

  private static final class OrderedListUserStateCacheKey extends UserStateCacheKeyBase {
    public OrderedListUserStateCacheKey(StateKey.OrderedListUserState proto) {
      super(
          OrderedListUserStateCacheKey.class,
          proto.getTransformId(),
          proto.getUserStateId(),
          proto.getWindow(),
          proto.getKey());
    }
  }

  private StateKey createOrderedListUserStateKey(
      String stateId, ByteString encodedKey, ByteString encodedWindow) {
    StateKey.Builder builder = StateKey.newBuilder();
    builder
        .getOrderedListUserStateBuilder()
        .setWindow(encodedWindow)
        .setKey(encodedKey)
        .setTransformId(ptransformId)
        .setUserStateId(stateId);
    return builder.build();
  }

  public void finalizeState() {
    // Persist all dirty state cells
    try {
      for (ThrowingRunnable runnable : stateFinalizers) {
        runnable.run();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    } catch (Exception e) {
      throw new IllegalStateException(e);
    } finally {
      stateFinalizers.clear();
      stateKeyObjectCache.clear();
      clearLastUserStateCache();
      if (encodedCurrentKeySupplier != null) {
        encodedCurrentKeySupplier.reset();
      }
      if (encodedCurrentWindowSupplier != null) {
        encodedCurrentWindowSupplier.reset();
      }
    }
  }
}
