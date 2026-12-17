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
package org.apache.beam.sdk.testing.benchmarks.dataflow;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.greaterThan;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.coders.MapCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.testing.benchmarks.dataflow.io.StreamingSourceFactory;
import org.apache.beam.sdk.testing.benchmarks.dataflow.streaming.AdvancedFleetStreamingTopologies;
import org.apache.beam.sdk.testing.benchmarks.dataflow.streaming.CoreStreamingTopologies;
import org.apache.beam.sdk.testing.benchmarks.dataflow.streaming.StatefulFleetStreamingTopologies;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.windowing.AfterProcessingTime;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.Repeatedly;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TimestampedValue;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** DirectRunner verification tests covering Java Streaming topologies S1-S21. */
@RunWith(JUnit4.class)
@SuppressWarnings({"nullness"})
public class StreamingTopologiesTest {

  @Rule public final transient TestPipeline p = TestPipeline.create();

  private static final Instant BASE_TIME = Instant.parse("2026-12-01T00:00:00Z");

  private PCollection<Row> sampleStream(String name) {
    TestStream.Builder<Row> builder = TestStream.create(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA));
    for (int i = 0; i < 20; i++) {
      String key = (i % 3 == 0) ? "hot_" + (i % 2) : "k_" + (i % 6);
      Row r =
          BenchmarkRecord.createRow(
              key,
              BASE_TIME.getMillis() + i * 1000L,
              i % 5,
              i % 10,
              10.0 + i,
              i % 3,
              BenchmarkRecord.makePayload(i, 128));
      builder =
          builder.addElements(TimestampedValue.of(r, BASE_TIME.plus(Duration.standardSeconds(i))));
    }
    TestStream<Row> stream =
        builder
            .advanceWatermarkTo(BASE_TIME.plus(Duration.standardMinutes(10)))
            .advanceProcessingTime(Duration.standardMinutes(5))
            .advanceWatermarkToInfinity();
    return p.apply(name, stream);
  }

  private PCollectionView<Map<String, String>> sampleLookup(String name) {
    Map<String, String> map = new HashMap<>();
    map.put("hot_0", "ref_hot0");
    map.put("k_1", "ref_k1");
    return p.apply(
            name,
            Create.of(Collections.singletonList(map))
                .withCoder(MapCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of())))
        .apply(name + "/View", View.asSingleton());
  }

  private void assertAtLeastOne(String label, PCollection<Row> col) {
    PAssert.that(col)
        .satisfies(
            rows -> {
              long total = 0L;
              for (Row ignored : rows) {
                total++;
              }
              assertThat(label + " must emit rows", total, greaterThan(0L));
              return null;
            });
  }

  @Test
  public void testCoreStreamingS1ToS7() {
    PCollection<Row> in = sampleStream("CoreStream");
    assertAtLeastOne("S1", CoreStreamingTopologies.applyS1StatelessPassthrough(in));
    assertAtLeastOne("S2", CoreStreamingTopologies.applyS2SingleHopGroupByKey(in, 60));
    assertAtLeastOne("S3", CoreStreamingTopologies.applyS3FixedWindowValueStateRmw(in, 120));
    assertAtLeastOne("S4", CoreStreamingTopologies.applyS4FixedWindowMapState(in, 120, 10));
    assertAtLeastOne("S5", CoreStreamingTopologies.applyS5SessionWindowsCombine(in, 30));
    assertAtLeastOne("S6", CoreStreamingTopologies.applyS6SlidingWindowsBagState(in, 60, 30));
    assertAtLeastOne("S7", CoreStreamingTopologies.applyS7FiveHopSerialShuffle(in, 60, 3));
    p.run().waitUntilFinish();
  }

  @Test
  public void testFleetStreamingS8ToS14() {
    PCollection<Row> in = sampleStream("FleetStream");
    PCollectionView<Map<String, String>> lookup = sampleLookup("FleetLookup");

    PCollectionTuple s8 =
        StatefulFleetStreamingTopologies.applyS8SideInputFixedWindowCombine(in, lookup, 60, 0.05);
    assertAtLeastOne("S8", s8.get(StatefulFleetStreamingTopologies.MAIN_TAG));

    assertAtLeastOne(
        "S9", StatefulFleetStreamingTopologies.applyS9HotColdSplitCombine(in, lookup, 60, 4));
    assertAtLeastOne(
        "S10", StatefulFleetStreamingTopologies.applyS10EarlyOnTimeLateCombine(in, 60, 15, 60));
    assertAtLeastOne("S11", StatefulFleetStreamingTopologies.applyS11RedistributeEtl(in, 16));
    assertAtLeastOne(
        "S12", StatefulFleetStreamingTopologies.applyS12ParallelStatefulEntities(in, 2, 1));

    PCollectionTuple s13 =
        StatefulFleetStreamingTopologies.applyS13SlidingMultiSinkFanout(in, 60, 30, 60);
    assertAtLeastOne("S13Rollup", s13.get(StatefulFleetStreamingTopologies.ROLLUP_TAG));

    PCollectionTuple s14 =
        StatefulFleetStreamingTopologies.applyS14GroupIntoBatchesRpc(in, "", 0L, 4, 100L, 0.05);
    assertAtLeastOne("S14Main", s14.get(StatefulFleetStreamingTopologies.MAIN_TAG));

    p.run().waitUntilFinish();
  }

  @Test
  public void testAdvancedStreamingS15ToS21() {
    PCollection<Row> in = sampleStream("AdvStream");
    PCollection<Row> right = sampleStream("AdvStreamRight");
    PCollectionView<Map<String, String>> lookup = sampleLookup("AdvLookup");

    assertAtLeastOne("S15", AdvancedFleetStreamingTopologies.applyS15DynamicDestPrep(in));
    assertAtLeastOne("S16", AdvancedFleetStreamingTopologies.applyS16WindowedFilePrep(in, 60));
    assertAtLeastOne(
        "S17", AdvancedFleetStreamingTopologies.applyS17SessionWindowsBagState(in, 60));

    List<PCollection<Row>> s18 = AdvancedFleetStreamingTopologies.applyS18EightWayDeMuxer(in, 4, 8);
    assertThat(s18.size(), greaterThan(3));

    assertAtLeastOne(
        "S19", AdvancedFleetStreamingTopologies.applyS19StreamStreamCoGroupByKey(in, right, 120));

    PCollectionTuple s20 = AdvancedFleetStreamingTopologies.applyS20TtlDedupAndSha256(in, 60, 4);
    assertAtLeastOne("S20Main", s20.get(AdvancedFleetStreamingTopologies.MAIN_TAG));

    PCollectionTuple s21 =
        AdvancedFleetStreamingTopologies.applyS21DeepFiveBoundaryDag(
            in, lookup, 10, 60, 4, 100L, 0.05);
    assertAtLeastOne("S21Main", s21.get(AdvancedFleetStreamingTopologies.MAIN_TAG));

    p.run().waitUntilFinish();
  }

  @Test
  public void testPeriodicLookupCollapsesMultipleImpulseTicks() {
    Map<String, String> tick1 = new HashMap<>();
    tick1.put("hot_0", "ref_v1");
    Map<String, String> tick2 = new HashMap<>();
    tick2.put("hot_0", "ref_v2");
    tick2.put("k_1", "ref_k1_v2");

    TestStream<Map<String, String>> multiTickStream =
        TestStream.create(MapCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
            .addElements(
                TimestampedValue.of(tick1, BASE_TIME),
                TimestampedValue.of(tick2, BASE_TIME.plus(Duration.standardMinutes(3))))
            .advanceProcessingTime(Duration.standardMinutes(5))
            .advanceWatermarkToInfinity();

    PCollection<Map<String, String>> rawMaps =
        p.apply("MultiTickLookup", multiTickStream)
            .apply(
                "GlobalRefreshWindow",
                Window.<Map<String, String>>into(new GlobalWindows())
                    .triggering(Repeatedly.forever(AfterProcessingTime.pastFirstElementInPane()))
                    .discardingFiredPanes());

    PCollectionView<Map<String, String>> lookup =
        StreamingSourceFactory.asLatestLookupView(rawMaps, "TestPeriodicLookup");

    PCollection<Row> in = sampleStream("MultiTickMainStream");
    assertAtLeastOne(
        "S9MultiTick",
        StatefulFleetStreamingTopologies.applyS9HotColdSplitCombine(in, lookup, 60, 4));
    p.run().waitUntilFinish();
  }
}
