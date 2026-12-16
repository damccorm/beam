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

import java.util.ArrayList;
import java.util.List;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.benchmarks.dataflow.batch.AnalyticalBatchTopologies;
import org.apache.beam.sdk.testing.benchmarks.dataflow.batch.ConnectorBatchTopologies;
import org.apache.beam.sdk.testing.benchmarks.dataflow.batch.CoreEngineBatchTopologies;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** DirectRunner verification tests covering all Java Batch topologies (B1-B17). */
@RunWith(JUnit4.class)
@SuppressWarnings({"nullness"})
public class BatchTopologiesTest {

  @Rule public final transient TestPipeline p = TestPipeline.create();

  private PCollection<Row> sampleRows(String name, int n, int keyMod) {
    List<Row> rows = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      rows.add(
          BenchmarkRecord.createRow(
              "k_" + (i % keyMod),
              1_700_000_000_000L + i,
              i % keyMod,
              i % 10,
              (double) (i + 1),
              i % 4,
              "payload_sample_" + (i % 7)));
    }
    return p.apply(name, Create.of(rows).withCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));
  }

  private void assertNonEmpty(String label, PCollection<Row> col) {
    PCollection<Long> cnt = col.apply(label + "/Count", Count.globally());
    PAssert.thatSingleton(cnt)
        .satisfies(
            c -> {
              assertThat(label + " must emit rows", c, greaterThan(0L));
              return null;
            });
  }

  @Test
  public void testCoreEngineBatchTopologiesB1ToB4() {
    PCollection<Row> in = sampleRows("CoreIn", 40, 8);
    assertNonEmpty("B1", CoreEngineBatchTopologies.applyB1MapOnly(in));
    assertNonEmpty("B2", CoreEngineBatchTopologies.applyB2RawGroupByKey(in));
    assertNonEmpty("B3", CoreEngineBatchTopologies.applyB3CombinePerKey(in, 4));
    assertNonEmpty("B4", CoreEngineBatchTopologies.applyB4FiveHopSerialShuffle(in, 5));
    p.run().waitUntilFinish();
  }

  @Test
  public void testB5ExactAndLshDedup() {
    PCollection<Row> in = sampleRows("B5In", 30, 30);
    PCollection<Row> out = AnalyticalBatchTopologies.applyB5ExactAndLshDedup(in, 32, 8);
    assertNonEmpty("B5", out);
    p.run().waitUntilFinish();
  }

  @Test
  public void testB7DeepMultiJoinDagAndB8AndB16() {
    PCollection<Row> store = sampleRows("Store", 20, 10);
    PCollection<Row> web = sampleRows("Web", 15, 10);
    PCollection<Row> cat = sampleRows("Catalog", 15, 10);
    PCollection<Row> cust = sampleRows("Customer", 10, 10);
    PCollection<Row> item = sampleRows("Item", 10, 10);

    assertNonEmpty(
        "B7", AnalyticalBatchTopologies.applyB7DeepMultiJoinDag(store, web, cat, cust, item));
    assertNonEmpty("B8", AnalyticalBatchTopologies.applyB8ThreeWayCoGroupByKey(store, web, cat));
    assertNonEmpty("B16", AnalyticalBatchTopologies.applyB16SideInputHashJoin(store, cust));
    p.run().waitUntilFinish();
  }

  @Test
  public void testB9AndB10AndB11AndB17() {
    PCollection<Row> s1 = sampleRows("S1", 25, 10);
    PCollection<Row> s2 = sampleRows("S2", 25, 10);
    PCollection<Row> s3 = sampleRows("S3", 25, 10);

    PCollectionTuple b9 = ConnectorBatchTopologies.applyB9BigtableBackfillJoin(s1, s2, 0.05);
    assertNonEmpty("B9Primary", b9.get(ConnectorBatchTopologies.PRIMARY_TAG));

    PCollectionTuple b10 =
        AnalyticalBatchTopologies.applyB10MultiSourceFlattenFanout(s1, s2, s3, 0.05);
    assertNonEmpty("B10Main", b10.get(AnalyticalBatchTopologies.MAIN_TAG));

    PCollection<Row> b11 = ConnectorBatchTopologies.applyB11HybridSmbPostMerge(s1, s2);
    assertNonEmpty("B11", b11);

    PCollectionTuple b17 = ConnectorBatchTopologies.applyB17BatchedRpcEnrichment(s1, "", 0L, 5);
    assertNonEmpty("B17Primary", b17.get(ConnectorBatchTopologies.PRIMARY_TAG));

    p.run().waitUntilFinish();
  }

  @Test
  public void testB13BloomJoinAndB15IterativeGraphLoop() {
    PCollection<Row> facts = sampleRows("Facts", 40, 20);
    PCollection<Row> dims = sampleRows("Dims", 5, 5);
    assertNonEmpty(
        "B13", AnalyticalBatchTopologies.applyB13BloomPreFilteredJoin(facts, dims, 0.01, 4));

    List<Row> edges = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      edges.add(BenchmarkRecord.createRow("e_" + i, 0L, i, (i + 1) % 6, 1.0, 0, "edge"));
    }
    PCollection<Row> edgeCol =
        p.apply("Edges", Create.of(edges).withCoder(RowCoder.of(BenchmarkRecord.BEAM_SCHEMA)));
    assertNonEmpty("B15", AnalyticalBatchTopologies.applyB15IterativeGraphLoop(edgeCol, 4));
    p.run().waitUntilFinish();
  }
}
