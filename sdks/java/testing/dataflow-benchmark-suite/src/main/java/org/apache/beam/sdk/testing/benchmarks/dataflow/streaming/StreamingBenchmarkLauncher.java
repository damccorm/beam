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
package org.apache.beam.sdk.testing.benchmarks.dataflow.streaming;

import java.util.List;
import java.util.Map;
import org.apache.beam.runners.dataflow.DataflowPipelineJob;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.benchmarks.dataflow.BenchmarkOptions;
import org.apache.beam.sdk.testing.benchmarks.dataflow.BenchmarkRecord;
import org.apache.beam.sdk.testing.benchmarks.dataflow.io.StreamingSinkFactory;
import org.apache.beam.sdk.testing.benchmarks.dataflow.io.StreamingSourceFactory;
import org.apache.beam.sdk.transforms.Partition;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;

/** Main CLI launcher for all Java Streaming benchmarks (S1-S21). */
@SuppressWarnings({"nullness"})
public final class StreamingBenchmarkLauncher {

  private StreamingBenchmarkLauncher() {}

  public static void main(String[] args) {
    BenchmarkOptions opts =
        PipelineOptionsFactory.fromArgs(args).withValidation().as(BenchmarkOptions.class);
    Pipeline p = Pipeline.create(opts);
    buildPipeline(p, opts);

    PipelineResult result = p.run();
    if (result instanceof DataflowPipelineJob) {
      System.out.println("SUBMITTED_JOB_ID=" + ((DataflowPipelineJob) result).getJobId());
    }
    if (!opts.getAsyncSubmit()) {
      result.waitUntilFinish();
    }
  }

  public static void buildPipeline(Pipeline p, BenchmarkOptions opts) {
    String topology = opts.getTopology().toUpperCase();
    switch (topology) {
      case "S1":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S1/Read");
          PCollection<Row> out = CoreStreamingTopologies.applyS1StatelessPassthrough(in);
          StreamingSinkFactory.writePrimary(out, opts, "S1/Write");
          break;
        }
      case "S2":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S2/Read");
          PCollection<Row> out =
              CoreStreamingTopologies.applyS2SingleHopGroupByKey(in, opts.getWindowDurationSec());
          StreamingSinkFactory.writePrimary(out, opts, "S2/Write");
          break;
        }
      case "S3":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S3/Read");
          PCollection<Row> out =
              CoreStreamingTopologies.applyS3FixedWindowValueStateRmw(
                  in, opts.getWindowDurationSec());
          StreamingSinkFactory.writePrimary(out, opts, "S3/Write");
          break;
        }
      case "S4":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S4/Read");
          PCollection<Row> out =
              CoreStreamingTopologies.applyS4FixedWindowMapState(
                  in, opts.getWindowDurationSec(), opts.getMapSubkeys());
          StreamingSinkFactory.writePrimary(out, opts, "S4/Write");
          break;
        }
      case "S5":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S5/Read");
          PCollection<Row> out =
              CoreStreamingTopologies.applyS5SessionWindowsCombine(in, opts.getSessionGapSec());
          StreamingSinkFactory.writePrimary(out, opts, "S5/Write");
          break;
        }
      case "S6":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S6/Read");
          PCollection<Row> out =
              CoreStreamingTopologies.applyS6SlidingWindowsBagState(
                  in, opts.getWindowDurationSec(), opts.getSlidePeriodSec());
          StreamingSinkFactory.writePrimary(out, opts, "S6/Write");
          break;
        }
      case "S7":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S7/Read");
          PCollection<Row> out =
              CoreStreamingTopologies.applyS7FiveHopSerialShuffle(
                  in, opts.getWindowDurationSec(), opts.getShuffleHops());
          StreamingSinkFactory.writePrimary(out, opts, "S7/Write");
          break;
        }
      case "S8":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S8/Read");
          PCollectionView<Map<String, String>> lookup =
              StreamingSourceFactory.readPeriodicBigQueryLookup(p, opts, "S8/Lookup");
          PCollectionTuple res =
              StatefulFleetStreamingTopologies.applyS8SideInputFixedWindowCombine(
                  in, lookup, opts.getWindowDurationSec(), opts.getDlqRate());
          StreamingSinkFactory.writePrimary(
              res.get(StatefulFleetStreamingTopologies.MAIN_TAG), opts, "S8/WriteMain");
          if (!opts.getPubsubDlqTopic().isEmpty()) {
            StreamingSinkFactory.writePubsub(
                res.get(StatefulFleetStreamingTopologies.DLQ_TAG),
                opts.getPubsubDlqTopic(),
                "S8/WriteDlq");
          }
          break;
        }
      case "S9":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S9/Read");
          PCollectionView<Map<String, String>> lookup =
              StreamingSourceFactory.readPeriodicBigQueryLookup(p, opts, "S9/Lookup");
          PCollection<Row> merged =
              StatefulFleetStreamingTopologies.applyS9HotColdSplitCombine(
                  in, lookup, opts.getWindowDurationSec(), opts.getHotSaltFactor());
          // Uniform 25% split across 4 parallel BigQuery ALO tables
          PCollectionList<Row> fourWay =
              merged.apply(
                  "S9/Partition4Tables",
                  Partition.of(
                      4,
                      (r, n) ->
                          (int)
                              Math.floorMod(
                                  BenchmarkRecord.hashString(r.getString("record_key")),
                                  (long) n)));
          String prefix =
              opts.getBigQueryOutputTablePrefix().isEmpty()
                  ? opts.getBigQueryOutputTable()
                  : opts.getBigQueryOutputTablePrefix();
          for (int i = 0; i < 4; i++) {
            StreamingSinkFactory.writeBigQuerySwaAlo(
                fourWay.get(i), prefix + "_t" + i, "S9/WriteBqAlo_" + i);
          }
          break;
        }
      case "S10":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S10/Read");
          PCollection<Row> out =
              StatefulFleetStreamingTopologies.applyS10EarlyOnTimeLateCombine(
                  in,
                  opts.getWindowDurationSec(),
                  opts.getEarlyTriggerSec(),
                  opts.getAllowedLatenessSec());
          StreamingSinkFactory.writePrimary(out, opts, "S10/Write");
          break;
        }
      case "S11":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S11/Read");
          PCollection<Row> out = StatefulFleetStreamingTopologies.applyS11RedistributeEtl(in, 4096);
          StreamingSinkFactory.writePrimary(out, opts, "S11/Write");
          break;
        }
      case "S12":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S12/Read");
          PCollection<Row> out =
              StatefulFleetStreamingTopologies.applyS12ParallelStatefulEntities(
                  in, opts.getEntityBranches(), opts.getFlushTimerSec());
          StreamingSinkFactory.writePrimary(out, opts, "S12/Write");
          break;
        }
      case "S13":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S13/Read");
          PCollectionTuple res =
              StatefulFleetStreamingTopologies.applyS13SlidingMultiSinkFanout(
                  in, opts.getWindowDurationSec(), opts.getSlidePeriodSec(), 300L);
          String prefix =
              opts.getBigQueryOutputTablePrefix().isEmpty()
                  ? opts.getBigQueryOutputTable()
                  : opts.getBigQueryOutputTablePrefix();
          if (!opts.getPubsubOutputTopic().isEmpty()) {
            StreamingSinkFactory.writePubsub(
                res.get(StatefulFleetStreamingTopologies.ALERT_TAG),
                opts.getPubsubOutputTopic(),
                "S13/WritePubsubAlerts");
          }
          StreamingSinkFactory.writeBigQueryStreamingInserts(
              res.get(StatefulFleetStreamingTopologies.INSERT_ALL_TAG),
              prefix + "_insert_all",
              "S13/WriteBqInsertAll");
          StreamingSinkFactory.writeBigQuerySwaEo(
              res.get(StatefulFleetStreamingTopologies.ROLLUP_TAG),
              prefix + "_rollup_eo",
              opts,
              "S13/WriteBqRollupEo");
          break;
        }
      case "S14":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S14/Read");
          PCollectionTuple res =
              StatefulFleetStreamingTopologies.applyS14GroupIntoBatchesRpc(
                  in,
                  opts.getMockRpcEndpoint(),
                  opts.getRpcLatencyMs(),
                  opts.getBatchSize(),
                  opts.getMaxBufferingDurationMs(),
                  opts.getDlqRate());
          StreamingSinkFactory.writePrimary(
              res.get(StatefulFleetStreamingTopologies.MAIN_TAG), opts, "S14/WriteMain");
          if (!opts.getPubsubDlqTopic().isEmpty()) {
            StreamingSinkFactory.writePubsub(
                res.get(StatefulFleetStreamingTopologies.DLQ_TAG),
                opts.getPubsubDlqTopic(),
                "S14/WriteDlq");
          }
          break;
        }
      case "S15":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S15/Read");
          PCollection<Row> prepped = AdvancedFleetStreamingTopologies.applyS15DynamicDestPrep(in);
          String prefix =
              opts.getBigQueryOutputTablePrefix().isEmpty()
                  ? opts.getBigQueryOutputTable()
                  : opts.getBigQueryOutputTablePrefix();
          StreamingSinkFactory.writeBigQueryDynamicAutoSharding(
              prepped, prefix, opts.getBqTriggeringFrequencySec(), "S15/WriteDynamicBq");
          break;
        }
      case "S16":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S16/Read");
          PCollection<Row> windowed =
              AdvancedFleetStreamingTopologies.applyS16WindowedFilePrep(
                  in, opts.getWindowDurationSec());
          StreamingSinkFactory.writeWindowedParquet(
              windowed, opts.getOutputUri(), opts.getOutputShards(), "S16/WriteWindowedParquet");
          break;
        }
      case "S17":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S17/Read");
          PCollection<Row> out =
              AdvancedFleetStreamingTopologies.applyS17SessionWindowsBagState(
                  in, opts.getSessionGapSec());
          StreamingSinkFactory.writePrimary(out, opts, "S17/Write");
          break;
        }
      case "S18":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S18/Read");
          List<PCollection<Row>> branches =
              AdvancedFleetStreamingTopologies.applyS18EightWayDeMuxer(in, 8, 1024);
          String psPrefix =
              opts.getPubsubOutputTopicPrefix().isEmpty()
                  ? opts.getPubsubOutputTopic()
                  : opts.getPubsubOutputTopicPrefix();
          String bqPrefix =
              opts.getBigQueryOutputTablePrefix().isEmpty()
                  ? opts.getBigQueryOutputTable()
                  : opts.getBigQueryOutputTablePrefix();
          // 6x Pub/Sub + 2x BigQuery ALO
          for (int i = 0; i < 6; i++) {
            StreamingSinkFactory.writePubsub(
                branches.get(i), psPrefix + "-" + i, "S18/WritePubsub_" + i);
          }
          for (int i = 6; i < 8; i++) {
            StreamingSinkFactory.writeBigQuerySwaAlo(
                branches.get(i), bqPrefix + "_alo_" + (i - 6), "S18/WriteBqAlo_" + (i - 6));
          }
          break;
        }
      case "S19":
        {
          PCollection<Row> left =
              StreamingSourceFactory.readKafka(
                  p, opts.getKafkaBootstrapServers(), opts.getKafkaInputTopic(), "S19/ReadLeft");
          PCollection<Row> right =
              StreamingSourceFactory.readKafka(
                  p,
                  opts.getKafkaBootstrapServers(),
                  opts.getKafkaSecondaryInputTopic(),
                  "S19/ReadRight");
          PCollection<Row> out =
              AdvancedFleetStreamingTopologies.applyS19StreamStreamCoGroupByKey(
                  left, right, opts.getWindowDurationSec());
          StreamingSinkFactory.writePrimary(out, opts, "S19/Write");
          break;
        }
      case "S20":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S20/Read");
          PCollectionTuple res =
              AdvancedFleetStreamingTopologies.applyS20TtlDedupAndSha256(
                  in, opts.getDedupTtlSec(), opts.getSha256Rounds());
          StreamingSinkFactory.writePrimary(
              res.get(AdvancedFleetStreamingTopologies.MAIN_TAG), opts, "S20/WriteMain");
          if (!opts.getPubsubDlqTopic().isEmpty()) {
            StreamingSinkFactory.writePubsub(
                res.get(AdvancedFleetStreamingTopologies.DLQ_TAG),
                opts.getPubsubDlqTopic(),
                "S20/WriteDupDlq");
          }
          break;
        }
      case "S21":
        {
          PCollection<Row> in = StreamingSourceFactory.readPrimary(p, opts, "S21/Read");
          PCollectionView<Map<String, String>> lookup =
              StreamingSourceFactory.readPeriodicBigQueryLookup(p, opts, "S21/Lookup");
          PCollectionTuple res =
              AdvancedFleetStreamingTopologies.applyS21DeepFiveBoundaryDag(
                  in,
                  lookup,
                  opts.getMapSubkeys(),
                  opts.getWindowDurationSec(),
                  opts.getBatchSize(),
                  opts.getMaxBufferingDurationMs(),
                  opts.getDlqRate());
          StreamingSinkFactory.writePrimary(
              res.get(AdvancedFleetStreamingTopologies.MAIN_TAG), opts, "S21/WriteMain");
          if (!opts.getPubsubDlqTopic().isEmpty()) {
            StreamingSinkFactory.writePubsub(
                res.get(AdvancedFleetStreamingTopologies.DLQ_TAG),
                opts.getPubsubDlqTopic(),
                "S21/WriteDlq");
          }
          break;
        }
      default:
        throw new IllegalArgumentException("Unsupported Java streaming topology: " + topology);
    }
  }
}
