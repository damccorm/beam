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

import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;

/** Unified PipelineOptions for all Java Batch (B1-B17) and Streaming (S1-S21) benchmarks. */
public interface BenchmarkOptions extends PipelineOptions {

  @Description("Instantiated benchmark ID (e.g., B1-I1, S8-I1).")
  @Default.String("B1-I1")
  String getBenchmarkId();

  void setBenchmarkId(String value);

  @Description("Topology identifier (B1..B17 for batch, S1..S21 for streaming).")
  @Default.String("B1")
  String getTopology();

  void setTopology(String value);

  @Description("Source connector kind (see catalog.py ConnectorKind values).")
  @Default.String("gcs_parquet")
  String getSourceKind();

  void setSourceKind(String value);

  @Description("Primary sink connector kind (see catalog.py ConnectorKind values).")
  @Default.String("gcs_write_files")
  String getSinkKind();

  void setSinkKind(String value);

  @Description("Optional secondary sink connector kind (e.g., bq_file_loads, pubsub_write).")
  @Default.String("")
  String getSecondarySinkKind();

  void setSecondarySinkKind(String value);

  @Description("Output file format for GCS WriteFiles (parquet, avro, jsonl).")
  @Default.String("parquet")
  String getOutputFormat();

  void setOutputFormat(String value);

  @Description("Primary GCS input prefix or file glob.")
  @Default.String("")
  String getInputUri();

  void setInputUri(String value);

  @Description("Secondary GCS input prefix (e.g., dim table, signals, SMB table 2).")
  @Default.String("")
  String getSecondaryInputUri();

  void setSecondaryInputUri(String value);

  @Description("Tertiary GCS input prefix (e.g., catalog_sales, SMB table 3).")
  @Default.String("")
  String getTertiaryInputUri();

  void setTertiaryInputUri(String value);

  @Description("Side-input GCS/lookup URI (e.g., customer, item, SMB lookup).")
  @Default.String("")
  String getSideInputUri();

  void setSideInputUri(String value);

  @Description("Second side-input GCS URI (e.g., TPC-DS item table in B7).")
  @Default.String("")
  String getSideInputItemUri();

  void setSideInputItemUri(String value);

  @Description("Primary GCS output prefix.")
  @Default.String("")
  String getOutputUri();

  void setOutputUri(String value);

  @Description("Dead-letter queue GCS prefix or Pub/Sub topic.")
  @Default.String("")
  String getDlqUri();

  void setDlqUri(String value);

  @Description("BigQuery input table spec (project:dataset.table).")
  @Default.String("")
  String getBigQueryInputTable();

  void setBigQueryInputTable(String value);

  @Description("Comma-separated BigQuery input tables (for B10 multi-table Flatten).")
  @Default.String("")
  String getBigQueryInputTables();

  void setBigQueryInputTables(String value);

  @Description("BigQuery output table spec (project:dataset.table).")
  @Default.String("")
  String getBigQueryOutputTable();

  void setBigQueryOutputTable(String value);

  @Description("BigQuery output table prefix for multi-sink / dynamic destinations (S9, S15, B10).")
  @Default.String("")
  String getBigQueryOutputTablePrefix();

  void setBigQueryOutputTablePrefix(String value);

  @Description("BigQuery lookup table for periodic side inputs (S8, S9, S21).")
  @Default.String("")
  String getBigQueryLookupTable();

  void setBigQueryLookupTable(String value);

  @Description("Iceberg catalog name.")
  @Default.String("benchmark_catalog")
  String getIcebergCatalogName();

  void setIcebergCatalogName(String value);

  @Description("Iceberg warehouse GCS location.")
  @Default.String("")
  String getIcebergWarehouse();

  void setIcebergWarehouse(String value);

  @Description("Iceberg input table identifier (db.table).")
  @Default.String("tpcds.store_sales")
  String getIcebergInputTable();

  void setIcebergInputTable(String value);

  @Description("Iceberg output table identifier (db.table).")
  @Default.String("bench_out.results")
  String getIcebergOutputTable();

  void setIcebergOutputTable(String value);

  @Description("Iceberg streaming triggering frequency in seconds.")
  @Default.Integer(60)
  int getIcebergTriggeringFrequencySec();

  void setIcebergTriggeringFrequencySec(int value);

  @Description("Cloud Bigtable project ID (defaults to GCP project if empty).")
  @Default.String("")
  String getBigtableProjectId();

  void setBigtableProjectId(String value);

  @Description("Cloud Bigtable instance ID.")
  @Default.String("beam-bench-bt")
  String getBigtableInstanceId();

  void setBigtableInstanceId(String value);

  @Description("Cloud Bigtable input table ID.")
  @Default.String("entities")
  String getBigtableInputTableId();

  void setBigtableInputTableId(String value);

  @Description("Cloud Bigtable output table ID.")
  @Default.String("entities_out")
  String getBigtableOutputTableId();

  void setBigtableOutputTableId(String value);

  @Description("Cloud Spanner instance ID.")
  @Default.String("beam-bench-spanner")
  String getSpannerInstanceId();

  void setSpannerInstanceId(String value);

  @Description("Cloud Spanner database ID.")
  @Default.String("benchmark_db")
  String getSpannerDatabaseId();

  void setSpannerDatabaseId(String value);

  @Description("Cloud Spanner table name for writes (S1-I9).")
  @Default.String("BenchmarkEvents")
  String getSpannerTable();

  void setSpannerTable(String value);

  @Description("Cloud Spanner Change Stream name (S1-I14).")
  @Default.String("BenchmarkChangeStream")
  String getSpannerChangeStreamName();

  void setSpannerChangeStreamName(String value);

  @Description("Cloud Spanner metadata database ID for Change Streams.")
  @Default.String("benchmark_metadata_db")
  String getSpannerMetadataDatabaseId();

  void setSpannerMetadataDatabaseId(String value);

  @Description("Pub/Sub input subscription path (projects/.../subscriptions/...).")
  @Default.String("")
  String getPubsubInputSubscription();

  void setPubsubInputSubscription(String value);

  @Description("Pub/Sub output topic path (projects/.../topics/...).")
  @Default.String("")
  String getPubsubOutputTopic();

  void setPubsubOutputTopic(String value);

  @Description("Pub/Sub output topic prefix for multi-topic fan-out (S18).")
  @Default.String("")
  String getPubsubOutputTopicPrefix();

  void setPubsubOutputTopicPrefix(String value);

  @Description("Pub/Sub DLQ topic path.")
  @Default.String("")
  String getPubsubDlqTopic();

  void setPubsubDlqTopic(String value);

  @Description("Kafka bootstrap servers (host:port).")
  @Default.String("localhost:9092")
  String getKafkaBootstrapServers();

  void setKafkaBootstrapServers(String value);

  @Description("Kafka input topic.")
  @Default.String("bench-input")
  String getKafkaInputTopic();

  void setKafkaInputTopic(String value);

  @Description("Secondary Kafka input topic (for S19 dual-topic CoGroupByKey join).")
  @Default.String("bench-input-right")
  String getKafkaSecondaryInputTopic();

  void setKafkaSecondaryInputTopic(String value);

  @Description("Kafka output topic (S11-I3 EOS).")
  @Default.String("bench-output")
  String getKafkaOutputTopic();

  void setKafkaOutputTopic(String value);

  @Description("Optional Kafka consumer group.id for isolating concurrent A/B streaming runs.")
  @Default.String("")
  String getKafkaConsumerGroup();

  void setKafkaConsumerGroup(String value);

  @Description("Mock RPC HTTP endpoint URL for B17/S14 (empty => deterministic in-worker latency).")
  @Default.String("")
  String getMockRpcEndpoint();

  void setMockRpcEndpoint(String value);

  // Topology-specific pinned parameters
  @Description("Combine hot-key fanout factor (B3-I2 uses 32; 0 disables).")
  @Default.Integer(0)
  int getHotKeyFanout();

  void setHotKeyFanout(int value);

  @Description("Top-K per key parameter (B4-I1 uses 10).")
  @Default.Integer(10)
  int getTopK();

  void setTopK(int value);

  @Description("LSH MinHash signature count (B5 uses 128).")
  @Default.Integer(128)
  int getMinHashSize();

  void setMinHashSize(int value);

  @Description("LSH band count (B5 uses 16).")
  @Default.Integer(16)
  int getLshBands();

  void setLshBands(int value);

  @Description("Number of SMB pre-sorted buckets (B11 uses 256).")
  @Default.Integer(256)
  int getSmbBuckets();

  void setSmbBuckets(int value);

  @Description("Bloom filter target false-positive rate (B13 uses 0.01).")
  @Default.Double(0.01)
  double getBloomFilterFpr();

  void setBloomFilterFpr(double value);

  @Description("Number of unrolled fixed-point loop rounds (B15 uses 12).")
  @Default.Integer(12)
  int getGraphLoopRounds();

  void setGraphLoopRounds(int value);

  @Description("GroupIntoBatches batch size (B17/S14/S21 use 50).")
  @Default.Integer(50)
  int getBatchSize();

  void setBatchSize(int value);

  @Description("GroupIntoBatches max buffering duration in ms (S14/S21 use 500).")
  @Default.Long(500L)
  long getMaxBufferingDurationMs();

  void setMaxBufferingDurationMs(long value);

  @Description("Simulated blocking RPC latency in ms (B17 uses 10, S14 uses 15).")
  @Default.Long(10L)
  long getRpcLatencyMs();

  void setRpcLatencyMs(long value);

  @Description("Primary streaming window duration in seconds.")
  @Default.Long(60L)
  long getWindowDurationSec();

  void setWindowDurationSec(long value);

  @Description("Sliding window period in seconds (S6 uses 10, S13 uses 60).")
  @Default.Long(10L)
  long getSlidePeriodSec();

  void setSlidePeriodSec(long value);

  @Description("Session window gap in seconds (S5 uses 30, S17 uses 180).")
  @Default.Long(30L)
  long getSessionGapSec();

  void setSessionGapSec(long value);

  @Description("Number of serial shuffle hops (S7 uses 5).")
  @Default.Integer(5)
  int getShuffleHops();

  void setShuffleHops(int value);

  @Description("MapState subkey count per key (S4/S21 use 100).")
  @Default.Integer(100)
  int getMapSubkeys();

  void setMapSubkeys(int value);

  @Description("Periodic side input refresh period in seconds (S8/S9/S21 use 180).")
  @Default.Long(180L)
  long getSideInputRefreshSec();

  void setSideInputRefreshSec(long value);

  @Description("Early processing-time trigger interval in seconds (S10 uses 15).")
  @Default.Long(15L)
  long getEarlyTriggerSec();

  void setEarlyTriggerSec(long value);

  @Description("Allowed lateness in seconds (S10 uses 360).")
  @Default.Long(360L)
  long getAllowedLatenessSec();

  void setAllowedLatenessSec(long value);

  @Description("Parallel entity ValueState branches (S12 uses 6).")
  @Default.Integer(6)
  int getEntityBranches();

  void setEntityBranches(int value);

  @Description("Entity state flush timer interval in seconds (S12 uses 60).")
  @Default.Long(60L)
  long getFlushTimerSec();

  void setFlushTimerSec(long value);

  @Description("Stateful TTL deduplication horizon in seconds (S20 uses 60).")
  @Default.Long(60L)
  long getDedupTtlSec();

  void setDedupTtlSec(long value);

  @Description("SHA-256 hash iterations for CPU-heavy ParDo (S20 uses 40).")
  @Default.Integer(40)
  int getSha256Rounds();

  void setSha256Rounds(int value);

  @Description("Number of output shards for WriteFiles (S16 uses 32).")
  @Default.Integer(32)
  int getOutputShards();

  void setOutputShards(int value);

  @Description("Number of BigQuery Storage Write API streams (128 default, 4 for S1-I6).")
  @Default.Integer(128)
  int getBqStorageWriteStreams();

  void setBqStorageWriteStreams(int value);

  @Description("BigQuery Storage Write API triggering frequency in seconds (5 default).")
  @Default.Integer(5)
  int getBqTriggeringFrequencySec();

  void setBqTriggeringFrequencySec(int value);

  @Description("BigQuery Streaming File Loads triggering frequency in seconds (S1-I10 uses 300).")
  @Default.Integer(300)
  int getBqFileLoadsTriggerSec();

  void setBqFileLoadsTriggerSec(int value);

  @Description("Enable BigQueryIO AutoSharding for dynamic destinations (S15).")
  @Default.Boolean(false)
  boolean getBqAutoSharding();

  void setBqAutoSharding(boolean value);

  @Description("Hot-key salt factor for S9 hot/cold split Combine (16 default).")
  @Default.Integer(16)
  int getHotSaltFactor();

  void setHotSaltFactor(int value);

  @Description("Deterministic DLQ fraction in [0, 1].")
  @Default.Double(0.01)
  double getDlqRate();

  void setDlqRate(double value);

  @Description("Dataset scale profile for generators (smoke, small, full).")
  @Default.String("small")
  String getScale();

  void setScale(String value);

  @Description("If true, do not waitUntilFinish (print SUBMITTED_JOB_ID and exit).")
  @Default.Boolean(false)
  boolean getAsyncSubmit();

  void setAsyncSubmit(boolean value);
}
