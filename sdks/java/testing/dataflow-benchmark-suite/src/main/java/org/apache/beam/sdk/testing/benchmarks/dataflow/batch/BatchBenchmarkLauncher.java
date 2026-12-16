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
package org.apache.beam.sdk.testing.benchmarks.dataflow.batch;

import org.apache.beam.runners.dataflow.DataflowPipelineJob;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.benchmarks.dataflow.BenchmarkOptions;
import org.apache.beam.sdk.testing.benchmarks.dataflow.io.BatchSinkFactory;
import org.apache.beam.sdk.testing.benchmarks.dataflow.io.BatchSourceFactory;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;

/** Main CLI launcher for all Java Batch benchmarks (B1-B17). */
@SuppressWarnings({"nullness"})
public final class BatchBenchmarkLauncher {

  private BatchBenchmarkLauncher() {}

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
      case "B1":
        {
          PCollection<Row> input = BatchSourceFactory.readPrimary(p, opts, "B1/Read");
          PCollection<Row> out = CoreEngineBatchTopologies.applyB1MapOnly(input);
          BatchSinkFactory.writePrimary(out, opts, "B1/Write");
          break;
        }
      case "B2":
        {
          PCollection<Row> input = BatchSourceFactory.readPrimary(p, opts, "B2/Read");
          PCollection<Row> out = CoreEngineBatchTopologies.applyB2RawGroupByKey(input);
          BatchSinkFactory.writePrimary(out, opts, "B2/Write");
          break;
        }
      case "B3":
        {
          PCollection<Row> input = BatchSourceFactory.readPrimary(p, opts, "B3/Read");
          PCollection<Row> out =
              CoreEngineBatchTopologies.applyB3CombinePerKey(input, opts.getHotKeyFanout());
          BatchSinkFactory.writePrimary(out, opts, "B3/Write");
          break;
        }
      case "B4":
        {
          PCollection<Row> input = BatchSourceFactory.readPrimary(p, opts, "B4/Read");
          PCollection<Row> out =
              CoreEngineBatchTopologies.applyB4FiveHopSerialShuffle(input, opts.getTopK());
          BatchSinkFactory.writePrimary(out, opts, "B4/Write");
          break;
        }
      case "B5":
        {
          PCollection<Row> input = BatchSourceFactory.readPrimary(p, opts, "B5/Read");
          PCollection<Row> out =
              AnalyticalBatchTopologies.applyB5ExactAndLshDedup(
                  input, opts.getMinHashSize(), opts.getLshBands());
          BatchSinkFactory.writePrimary(out, opts, "B5/Write");
          break;
        }
      case "B7":
        {
          PCollection<Row> store =
              BatchSourceFactory.readParquet(p, opts.getInputUri(), "B7/Store");
          PCollection<Row> web =
              BatchSourceFactory.readParquet(p, opts.getSecondaryInputUri(), "B7/Web");
          PCollection<Row> cat =
              BatchSourceFactory.readParquet(p, opts.getTertiaryInputUri(), "B7/Catalog");
          PCollection<Row> cust =
              BatchSourceFactory.readParquet(p, opts.getSideInputUri(), "B7/Customer");
          PCollection<Row> item =
              BatchSourceFactory.readParquet(p, opts.getSideInputItemUri(), "B7/Item");
          PCollection<Row> out =
              AnalyticalBatchTopologies.applyB7DeepMultiJoinDag(store, web, cat, cust, item);
          BatchSinkFactory.writePrimary(out, opts, "B7/WritePrimary");
          if (!opts.getSecondarySinkKind().isEmpty()) {
            BatchSinkFactory.writeByKind(
                out,
                opts,
                opts.getSecondarySinkKind(),
                opts.getOutputUri() + "/secondary",
                opts.getBigQueryOutputTable(),
                "B7/WriteSecondary");
          }
          break;
        }
      case "B8":
        {
          PCollection<Row> store =
              BatchSourceFactory.readParquet(p, opts.getInputUri(), "B8/Store");
          PCollection<Row> web =
              BatchSourceFactory.readParquet(p, opts.getSecondaryInputUri(), "B8/Web");
          PCollection<Row> cat =
              BatchSourceFactory.readParquet(p, opts.getTertiaryInputUri(), "B8/Catalog");
          PCollection<Row> out =
              AnalyticalBatchTopologies.applyB8ThreeWayCoGroupByKey(store, web, cat);
          BatchSinkFactory.writePrimary(out, opts, "B8/Write");
          break;
        }
      case "B9":
        {
          PCollection<Row> entities =
              BatchSourceFactory.readBigtable(p, opts, "B9/BigtableEntities");
          PCollection<Row> signals =
              BatchSourceFactory.readAvro(p, opts.getSecondaryInputUri(), "B9/AvroSignals");
          PCollectionTuple res =
              ConnectorBatchTopologies.applyB9BigtableBackfillJoin(
                  entities, signals, opts.getDlqRate());
          BatchSinkFactory.writeBigtable(
              res.get(ConnectorBatchTopologies.PRIMARY_TAG), opts, "B9/WriteBigtable");
          if (!opts.getPubsubOutputTopic().isEmpty()) {
            BatchSinkFactory.writePubsub(
                res.get(ConnectorBatchTopologies.AUDIT_OR_NOHIT_TAG),
                opts.getPubsubOutputTopic(),
                "B9/WritePubsubAudit");
          }
          BatchSinkFactory.writeDlq(
              res.get(ConnectorBatchTopologies.DLQ_TAG),
              opts.getDlqUri(),
              opts.getPubsubDlqTopic(),
              "B9/WriteDlq");
          break;
        }
      case "B10":
        {
          String[] tables = opts.getBigQueryInputTables().split(",", -1);
          String t1 = tables.length > 0 ? tables[0].trim() : opts.getBigQueryInputTable();
          String t2 = tables.length > 1 ? tables[1].trim() : t1;
          String t3 = tables.length > 2 ? tables[2].trim() : t1;
          PCollection<Row> s1 =
              BatchSourceFactory.readBigQuery(
                  p, t1, BigQueryIO.TypedRead.Method.DIRECT_READ, "B10/Read1");
          PCollection<Row> s2 =
              BatchSourceFactory.readBigQuery(
                  p, t2, BigQueryIO.TypedRead.Method.DIRECT_READ, "B10/Read2");
          PCollection<Row> s3 =
              BatchSourceFactory.readBigQuery(
                  p, t3, BigQueryIO.TypedRead.Method.DIRECT_READ, "B10/Read3");
          PCollectionTuple res =
              AnalyticalBatchTopologies.applyB10MultiSourceFlattenFanout(
                  s1, s2, s3, opts.getDlqRate());
          String bqPrefix =
              opts.getBigQueryOutputTablePrefix().isEmpty()
                  ? opts.getBigQueryOutputTable()
                  : opts.getBigQueryOutputTablePrefix();
          BatchSinkFactory.writeBigQuery(
              res.get(AnalyticalBatchTopologies.MAIN_TAG),
              bqPrefix + "_sink_a",
              BigQueryIO.Write.Method.FILE_LOADS,
              "B10/WriteBqA");
          BatchSinkFactory.writeBigQuery(
              res.get(AnalyticalBatchTopologies.SECONDARY_TAG),
              bqPrefix + "_sink_b",
              BigQueryIO.Write.Method.FILE_LOADS,
              "B10/WriteBqB");
          BatchSinkFactory.writeDlq(
              res.get(AnalyticalBatchTopologies.DLQ_TAG), opts.getDlqUri(), "", "B10/WriteDlq");
          break;
        }
      case "B11":
        {
          PCollection<Row> smb =
              BatchSourceFactory.readSortedBucketsCoMerge(
                  p,
                  opts.getInputUri(),
                  opts.getSecondaryInputUri(),
                  opts.getTertiaryInputUri(),
                  opts.getSmbBuckets(),
                  "B11/SmbCoRead");
          PCollection<Row> lookup =
              BatchSourceFactory.readAvro(p, opts.getSideInputUri(), "B11/LookupAvro");
          PCollection<Row> out = ConnectorBatchTopologies.applyB11HybridSmbPostMerge(smb, lookup);
          BatchSinkFactory.writePrimary(out, opts, "B11/WritePrimary");
          if (!opts.getSecondarySinkKind().isEmpty()) {
            BatchSinkFactory.writeByKind(
                out,
                opts,
                opts.getSecondarySinkKind(),
                opts.getOutputUri() + "/secondary",
                opts.getBigQueryOutputTable(),
                "B11/WriteSecondary");
          }
          break;
        }
      case "B13":
        {
          PCollection<Row> facts =
              BatchSourceFactory.readParquet(p, opts.getInputUri(), "B13/Facts");
          PCollection<Row> dims =
              BatchSourceFactory.readParquet(p, opts.getSecondaryInputUri(), "B13/Dims");
          PCollection<Row> out =
              AnalyticalBatchTopologies.applyB13BloomPreFilteredJoin(
                  facts, dims, opts.getBloomFilterFpr(), 100);
          BatchSinkFactory.writePrimary(out, opts, "B13/Write");
          break;
        }
      case "B15":
        {
          PCollection<Row> edges =
              BatchSourceFactory.readParquet(p, opts.getInputUri(), "B15/Edges");
          PCollection<Row> out =
              AnalyticalBatchTopologies.applyB15IterativeGraphLoop(
                  edges, opts.getGraphLoopRounds());
          BatchSinkFactory.writePrimary(out, opts, "B15/Write");
          break;
        }
      case "B16":
        {
          PCollection<Row> facts =
              BatchSourceFactory.readParquet(p, opts.getInputUri(), "B16/Facts");
          PCollection<Row> dim =
              BatchSourceFactory.readParquet(p, opts.getSideInputUri(), "B16/CustomerLookup");
          PCollection<Row> out = AnalyticalBatchTopologies.applyB16SideInputHashJoin(facts, dim);
          BatchSinkFactory.writePrimary(out, opts, "B16/Write");
          break;
        }
      case "B17":
        {
          PCollection<Row> input = BatchSourceFactory.readAvro(p, opts.getInputUri(), "B17/Read");
          PCollectionTuple res =
              ConnectorBatchTopologies.applyB17BatchedRpcEnrichment(
                  input, opts.getMockRpcEndpoint(), opts.getRpcLatencyMs(), opts.getBatchSize());
          BatchSinkFactory.writeGcsFiles(
              res.get(ConnectorBatchTopologies.PRIMARY_TAG),
              opts.getOutputUri() + "/success",
              opts.getOutputFormat(),
              "B17/WriteSuccess");
          BatchSinkFactory.writeGcsFiles(
              res.get(ConnectorBatchTopologies.AUDIT_OR_NOHIT_TAG),
              opts.getOutputUri() + "/nohit",
              opts.getOutputFormat(),
              "B17/WriteNoHit");
          BatchSinkFactory.writeDlq(
              res.get(ConnectorBatchTopologies.DLQ_TAG), opts.getDlqUri(), "", "B17/WriteDlq");
          break;
        }
      default:
        throw new IllegalArgumentException("Unsupported Java batch topology: " + topology);
    }
  }
}
