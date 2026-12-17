#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""GCP infrastructure config and fixture provisioning helpers for Dataflow benchmarks."""

from dataclasses import dataclass
from dataclasses import field
import json
import logging
import subprocess
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Sequence
from typing import Set

from .catalog import BATCH_DATASETS
from .catalog import BenchmarkSpec
from .catalog import ConnectorKind
from .catalog import STREAMING_DATASETS

LOG = logging.getLogger(__name__)


@dataclass
class InfraConfig:
  """External GCP fixture endpoints and storage prefixes (us-central1)."""
  project: str
  region: str = 'us-central1'
  gcs_bucket: str = ''
  bq_dataset: str = 'dataflow_benchmark_suite'
  iceberg_warehouse: str = ''
  bigtable_instance: str = 'beam-bench-bt'
  bigtable_input_table: str = 'entities'
  bigtable_output_table: str = 'entities_out'
  spanner_instance: str = 'beam-bench-spanner'
  spanner_database: str = 'benchmark_db'
  spanner_metadata_database: str = 'benchmark_metadata_db'
  spanner_table: str = 'BenchmarkEvents'
  spanner_change_stream: str = 'BenchmarkChangeStream'
  kafka_bootstrap_servers: str = 'localhost:9092'
  kafka_cluster: str = ''
  subnetwork: str = ''
  mock_rpc_endpoint: str = ''
  dataset_base_uri: str = ''
  pubsub_prefix: str = 'df-bench'
  extra: Dict[str, Any] = field(default_factory=dict)

  def __post_init__(self):
    if self.gcs_bucket and not self.gcs_bucket.startswith('gs://'):
      self.gcs_bucket = f'gs://{self.gcs_bucket}'
    bucket = self.gcs_bucket.rstrip('/')
    if not self.dataset_base_uri and bucket:
      self.dataset_base_uri = f'{bucket}/datasets'
    if not self.iceberg_warehouse and bucket:
      self.iceberg_warehouse = f'{bucket}/iceberg_warehouse'

  @classmethod
  def from_file(cls, path: str, *, project: str, region: str, gcs_bucket: str) -> 'InfraConfig':
    with open(path, 'r', encoding='utf-8') as f:
      data = json.load(f)
    data.setdefault('project', project)
    data.setdefault('region', region)
    if gcs_bucket:
      data['gcs_bucket'] = gcs_bucket
    return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})

  def pubsub_topic(self, suffix: str) -> str:
    return f'projects/{self.project}/topics/{self.pubsub_prefix}-{suffix}'

  def pubsub_subscription(self, suffix: str) -> str:
    return f'projects/{self.project}/subscriptions/{self.pubsub_prefix}-{suffix}-sub'

  def bq_table(self, table: str) -> str:
    return f'{self.project}:{self.bq_dataset}.{table}'


def _gcloud(args: Sequence[str], *, dry_run: bool = False, ignore_errors: bool = True) -> None:
  cmd = ['gcloud'] + list(args)
  if dry_run:
    LOG.info('[dry-run] %s', ' '.join(cmd))
    return
  proc = subprocess.run(cmd, capture_output=True, text=True)
  if proc.returncode != 0 and not ignore_errors:
    raise RuntimeError(f'Command failed ({proc.returncode}): {" ".join(cmd)}\n{proc.stderr}')


def ensure_core_gcp_fixtures(
    infra: InfraConfig,
    specs: Sequence[BenchmarkSpec],
    *,
    scale: str = 'full',
    dry_run: bool = False,
) -> Dict[str, List[str]]:
  """Ensures required BQ, Pub/Sub, Bigtable, Spanner, and Managed Kafka fixtures exist."""
  created: Dict[str, List[str]] = {
      'bigquery': [],
      'pubsub_topics': [],
      'pubsub_subs': [],
      'bigtable_tables': [],
      'spanner_databases': [],
      'kafka_topics': [],
  }

  # 1. BigQuery dataset + periodic reference lookup table
  bq_cmd = ['bq', '--location', infra.region, 'mk', '-d', f'{infra.project}:{infra.bq_dataset}']
  if dry_run:
    LOG.info('[dry-run] %s', ' '.join(bq_cmd))
  else:
    subprocess.run(bq_cmd, capture_output=True, text=True)
  created['bigquery'].append(f'{infra.project}:{infra.bq_dataset}')

  needs_lookup_bq = any(ConnectorKind.BQ_PERIODIC_SIDE_INPUT in s.sources for s in specs)
  if needs_lookup_bq and not dry_run:
    ref_tbl = f'{infra.project}.{infra.bq_dataset}.periodic_reference_lookup'
    sql = (
        f'CREATE TABLE IF NOT EXISTS `{ref_tbl}` AS '
        'SELECT CONCAT("k_", CAST(n AS STRING)) AS record_key, '
        'CONCAT("ref_payload_", CAST(n AS STRING)) AS payload '
        'FROM UNNEST(GENERATE_ARRAY(0, 9999)) AS n'
    )
    subprocess.run(
        ['bq', 'query', '--use_legacy_sql=false', f'--project_id={infra.project}', sql],
        capture_output=True,
        text=True,
    )

  # 2. Pub/Sub topics & subscriptions required by selected benchmarks
  needed_topics: Set[str] = set()
  needed_subs: Set[tuple] = set()
  needed_kafka_topics: Set[str] = set()
  needs_bigtable = False
  needs_spanner = False
  for spec in specs:
    ds_key = spec.datasets[0]
    ds_slug = ds_key.replace('_', '-')
    if ConnectorKind.PUBSUB_READ in spec.sources:
      t = f'{infra.pubsub_prefix}-in-{ds_slug}'
      needed_topics.add(t)
      # Provision dedicated per-side Pub/Sub subscriptions so concurrent A/B
      # streaming jobs each receive the full message stream without stealing
      # messages from one another.
      needed_subs.add((t, f'{t}-{spec.id.lower()}-a-sub'))
      needed_subs.add((t, f'{t}-{spec.id.lower()}-b-sub'))
    if ConnectorKind.PUBSUB_WRITE in spec.sinks or ConnectorKind.PUBSUB_BATCH_PUBLISH in spec.sinks:
      t = f'{infra.pubsub_prefix}-out-{spec.id.lower()}'
      needed_topics.add(t)
      if spec.topology == 'S18':
        for i in range(6):
          needed_topics.add(f'{t}-{i}')
    if ConnectorKind.DLQ_SINK in spec.sinks or spec.topology == 'B9':
      needed_topics.add(f'{infra.pubsub_prefix}-dlq-{spec.id.lower()}')
    if ConnectorKind.BIGTABLE_SCAN in spec.sources or ConnectorKind.BIGTABLE_WRITE in spec.sinks:
      needs_bigtable = True
    if ConnectorKind.SPANNER_CDC_READ in spec.sources or ConnectorKind.SPANNER_WRITE in spec.sinks:
      needs_spanner = True
    if (ConnectorKind.KAFKA_READ_BALANCED in spec.sources
        or ConnectorKind.KAFKA_READ_OVERPARTITIONED in spec.sources):
      kt = f'bench-{ds_slug}-1024p' if ConnectorKind.KAFKA_READ_OVERPARTITIONED in spec.sources else f'bench-{ds_slug}-64p'
      needed_kafka_topics.add(kt)
      if spec.topology == 'S19':
        needed_kafka_topics.add(f'{kt}-right')
    if ConnectorKind.KAFKA_WRITE_EOS in spec.sinks:
      needed_kafka_topics.add(f'bench-out-{spec.id.lower()}')

  for topic in sorted(needed_topics):
    _gcloud(['pubsub', 'topics', 'create', topic, f'--project={infra.project}', '--quiet'], dry_run=dry_run)
    created['pubsub_topics'].append(topic)

  for topic, sub in sorted(needed_subs):
    _gcloud(
        ['pubsub', 'subscriptions', 'create', sub, f'--topic={topic}', f'--project={infra.project}', '--quiet'],
        dry_run=dry_run)
    created['pubsub_subs'].append(sub)

  # 3. Bigtable tables (column family 'cf')
  if needs_bigtable and infra.bigtable_instance:
    for tbl in sorted({infra.bigtable_input_table, infra.bigtable_output_table}):
      _gcloud([
          'bigtable', 'tables', 'create', tbl,
          f'--instance={infra.bigtable_instance}',
          '--column-families=cf',
          f'--project={infra.project}',
          '--quiet',
      ], dry_run=dry_run)
      created['bigtable_tables'].append(tbl)

  # 4. Spanner databases, BenchmarkEvents table, and Change Stream DDL
  if needs_spanner and infra.spanner_instance:
    ddl = (
        f'CREATE TABLE {infra.spanner_table} ('
        'record_key STRING(MAX) NOT NULL, '
        'event_ts_ms INT64, '
        'customer_id INT64, '
        'item_id INT64, '
        'metric_value FLOAT64, '
        'category INT64, '
        'payload STRING(MAX)'
        ') PRIMARY KEY (record_key);'
        f'CREATE CHANGE STREAM {infra.spanner_change_stream} '
        f'FOR {infra.spanner_table} '
        "OPTIONS (retention_period = '24h', value_capture_type = 'NEW_ROW');"
    )
    _gcloud([
        'spanner', 'databases', 'create', infra.spanner_database,
        f'--instance={infra.spanner_instance}',
        f'--ddl={ddl}',
        f'--project={infra.project}',
        '--quiet',
    ], dry_run=dry_run)
    _gcloud([
        'spanner', 'databases', 'create', infra.spanner_metadata_database,
        f'--instance={infra.spanner_instance}',
        f'--project={infra.project}',
        '--quiet',
    ], dry_run=dry_run)
    created['spanner_databases'].extend([infra.spanner_database, infra.spanner_metadata_database])

  # 5. Google Managed Kafka topics
  if needed_kafka_topics and infra.kafka_cluster:
    partitions = 16 if scale != 'full' else 64
    for kt in sorted(needed_kafka_topics):
      _gcloud([
          'managed-kafka', 'topics', 'create', kt,
          f'--cluster={infra.kafka_cluster}',
          f'--location={infra.region}',
          f'--partitions={partitions}',
          '--replication-factor=3',
          f'--project={infra.project}',
          '--quiet',
      ], dry_run=dry_run)
      created['kafka_topics'].append(kt)

  return created


def resolve_benchmark_io_args(
    spec: BenchmarkSpec,
    infra: InfraConfig,
    run_tag: str,
    *,
    use_camel_case: bool,
    scale: str = 'full',
    side: str = '',
) -> List[str]:
  """Builds benchmark-specific IO/dataset/topology CLI arguments for Java or Python launchers."""
  def arg(camel: str, snake: str, val: Any) -> str:
    return f'--{camel if use_camel_case else snake}={val}'

  side_slug = side.strip().lower()
  scoped_tag = f'{run_tag}_{side_slug}' if side_slug else run_tag
  ds_base = infra.dataset_base_uri.rstrip('/')
  out_base = f'{infra.gcs_bucket.rstrip("/")}/outputs/{scoped_tag}/{spec.id.lower()}'
  ds = spec.datasets[0]
  args: List[str] = [
      arg('benchmarkId', 'benchmark_id', spec.id),
      arg('topology', 'topology', spec.topology),
      arg('outputUri', 'output_uri', out_base),
      arg('dlqUri', 'dlq_uri', f'{out_base}/dlq'),
  ]
  if use_camel_case:
    args.append(f'--sourceKind={spec.sources[0].value}')
    args.append(f'--sinkKind={spec.sinks[0].value}')
    if len(spec.sinks) > 1:
      args.append(f'--secondarySinkKind={spec.sinks[1].value}')

  # Batch dataset bindings
  if ds == 'tpcds_sf300':
    args.append(arg('inputUri', 'input_uri', f'{ds_base}/tpcds_sf300/parquet/store_sales/*.parquet'))
    args.append(arg('secondaryInputUri', 'secondary_input_uri', f'{ds_base}/tpcds_sf300/parquet/web_sales/*.parquet'))
    args.append(arg('tertiaryInputUri', 'tertiary_input_uri', f'{ds_base}/tpcds_sf300/parquet/catalog_sales/*.parquet'))
    args.append(arg('sideInputUri', 'side_input_uri', f'{ds_base}/tpcds_sf300/parquet/customer/*.parquet'))
    args.append(arg('sideInputItemUri', 'side_input_item_uri', f'{ds_base}/tpcds_sf300/parquet/item/*.parquet'))
    args.append(arg('bigQueryInputTable', 'bq_input_table', infra.bq_table('tpcds_store_sales')))
    args.append(
        arg(
            'bigQueryInputTables',
            'bq_input_tables',
            ','.join([
                infra.bq_table('tpcds_store_sales'),
                infra.bq_table('tpcds_web_sales'),
                infra.bq_table('tpcds_catalog_sales'),
            ])))
  elif ds == 'many_small_files_csv':
    args.append(arg('inputUri', 'input_uri', f'{ds_base}/many_small_files_csv/*.csv'))
  elif ds == 'micro_batch_parquet':
    args.append(arg('inputUri', 'input_uri', f'{ds_base}/micro_batch_parquet/*.parquet'))
  elif ds in ('synthetic_uniform_kv', 'synthetic_hotkey_skewed_kv', 'synthetic_giant_value_blobs'):
    args.append(arg('inputUri', 'input_uri', f'{ds_base}/{ds}/*.avro'))
  elif ds == 'synthetic_dedup_corpus':
    args.append(arg('inputUri', 'input_uri', f'{ds_base}/synthetic_dedup_corpus/manifest*.txt'))
  elif ds == 'synthetic_media_dicom_blobs':
    args.append(arg('inputUri', 'input_uri', f'{ds_base}/synthetic_media_dicom_blobs/manifest*.jsonl'))
  elif ds == 'bigtable_entities_and_avro_signals':
    args.append(arg('secondaryInputUri', 'secondary_input_uri', f'{ds_base}/bigtable_signals_avro/*.avro'))
  elif ds == 'presorted_smb_256':
    args.append(arg('inputUri', 'input_uri', f'{ds_base}/presorted_smb_256/table1'))
    args.append(arg('secondaryInputUri', 'secondary_input_uri', f'{ds_base}/presorted_smb_256/table2'))
    args.append(arg('tertiaryInputUri', 'tertiary_input_uri', f'{ds_base}/presorted_smb_256/table3'))
    args.append(arg('sideInputUri', 'side_input_uri', f'{ds_base}/presorted_smb_256/lookup/*.avro'))
  elif ds == 'kaggle_criteo_scaled':
    if ConnectorKind.GCS_TFRECORD in spec.sources:
      args.append(arg('inputUri', 'input_uri', f'{ds_base}/kaggle_criteo_scaled/tfrecord/*.tfrecord.gz'))
    else:
      args.append(arg('inputUri', 'input_uri', f'{ds_base}/kaggle_criteo_scaled/parquet/*.parquet'))
  elif ds == 'bloom_join_parquet':
    args.append(arg('inputUri', 'input_uri', f'{ds_base}/bloom_join_parquet/facts/*.parquet'))
    args.append(arg('secondaryInputUri', 'secondary_input_uri', f'{ds_base}/bloom_join_parquet/dims/*.parquet'))
  elif ds == 'rmat_graph_edges':
    args.append(arg('inputUri', 'input_uri', f'{ds_base}/rmat_graph_edges/*.parquet'))
  elif ds == 'imagenet_1m_jpegs':
    args.append(arg('inputUri', 'input_uri', f'{ds_base}/imagenet_1m_jpegs/manifest*.jsonl'))
  elif ds == 'sentences_2m_nlp':
    args.append(arg('bigQueryInputTable', 'bq_input_table', infra.bq_table('sentences_2m_nlp')))
  elif ds == 'gcs_microbatch_file_stream':
    args.append(arg('inputUri', 'input_uri', f'{ds_base}/streaming_microbatch/*.jsonl'))

  # Output BigQuery / Iceberg / Bigtable / Spanner / Kafka / PubSub / Mock RPC bindings
  safe_table = f"out_{spec.id.lower().replace('-', '_')}_{scoped_tag.replace('-', '_')}"
  args.append(arg('bigQueryOutputTable', 'bq_output_table', infra.bq_table(safe_table)))
  args.append(arg('bigQueryOutputTablePrefix', 'bq_output_table_prefix', infra.bq_table(safe_table)))
  args.append(arg('bigQueryLookupTable', 'bq_lookup_table', infra.bq_table('periodic_reference_lookup')))
  args.append(arg('icebergWarehouse', 'iceberg_warehouse', infra.iceberg_warehouse))
  args.append(arg('icebergOutputTable', 'iceberg_output_table', f'bench_out.{safe_table}'))

  if use_camel_case:
    args.append(f'--bigtableInstanceId={infra.bigtable_instance}')
    args.append(f'--bigtableInputTableId={infra.bigtable_input_table}')
    args.append(f'--bigtableOutputTableId={infra.bigtable_output_table}')
    args.append(f'--spannerInstanceId={infra.spanner_instance}')
    args.append(f'--spannerDatabaseId={infra.spanner_database}')
    args.append(f'--spannerMetadataDatabaseId={infra.spanner_metadata_database}')
    args.append(f'--spannerTable={infra.spanner_table}')
    args.append(f'--spannerChangeStreamName={infra.spanner_change_stream}')
    if infra.mock_rpc_endpoint:
      args.append(f'--mockRpcEndpoint={infra.mock_rpc_endpoint}')

  # Streaming messaging bindings
  ds_slug = ds.replace('_', '-')
  sub_suffix = f'-{side_slug}-sub' if side_slug else '-sub'
  args.append(arg('pubsubInputSubscription', 'pubsub_input_subscription',
                  f'projects/{infra.project}/subscriptions/{infra.pubsub_prefix}-in-{ds_slug}-{spec.id.lower()}{sub_suffix}'))
  args.append(arg('pubsubOutputTopic', 'pubsub_output_topic',
                  infra.pubsub_topic(f'out-{spec.id.lower()}')))
  if use_camel_case:
    args.append(f'--pubsubOutputTopicPrefix={infra.pubsub_topic(f"out-{spec.id.lower()}")}')
  args.append(arg('pubsubDlqTopic', 'pubsub_dlq_topic',
                  infra.pubsub_topic(f'dlq-{spec.id.lower()}')))
  args.append(arg('kafkaBootstrapServers', 'kafka_bootstrap_servers', infra.kafka_bootstrap_servers))
  kafka_topic = f'bench-{ds_slug}-1024p' if ConnectorKind.KAFKA_READ_OVERPARTITIONED in spec.sources else f'bench-{ds_slug}-64p'
  args.append(arg('kafkaInputTopic', 'kafka_input_topic', kafka_topic))
  kafka_group = f'dfbench-{spec.id.lower()}-{scoped_tag}'.replace('_', '-')
  args.append(arg('kafkaConsumerGroup', 'kafka_consumer_group', kafka_group))
  if use_camel_case:
    args.append(f'--kafkaSecondaryInputTopic={kafka_topic}-right')
    args.append(f'--kafkaOutputTopic=bench-out-{spec.id.lower()}')

  # Topology-specific constants from catalog
  tp = spec.topology_params
  mapping = [
      ('output_format', 'outputFormat', None),
      ('hot_key_fanout', 'hotKeyFanout', None),
      ('top_k', 'topK', None),
      ('minhash_size', 'minHashSize', 'minhash_size'),
      ('lsh_bands', 'lshBands', 'lsh_bands'),
      ('num_buckets', 'smbBuckets', None),
      ('bloom_fpr', 'bloomFilterFpr', None),
      ('rounds', 'graphLoopRounds', None),
      ('batch_size', 'batchSize', 'batch_size'),
      ('max_buffer_ms', 'maxBufferingDurationMs', None),
      ('rpc_latency_ms', 'rpcLatencyMs', None),
      ('window_sec', 'windowDurationSec', 'window_sec'),
      ('slide_sec', 'slidePeriodSec', None),
      ('session_gap_sec', 'sessionGapSec', None),
      ('shuffle_hops', 'shuffleHops', None),
      ('subkeys_per_key', 'mapSubkeys', None),
      ('map_subkeys', 'mapSubkeys', None),
      ('side_input_refresh_sec', 'sideInputRefreshSec', 'side_input_refresh_sec'),
      ('early_trigger_sec', 'earlyTriggerSec', None),
      ('allowed_lateness_sec', 'allowedLatenessSec', None),
      ('entity_branches', 'entityBranches', None),
      ('flush_timer_sec', 'flushTimerSec', None),
      ('ttl_sec', 'dedupTtlSec', None),
      ('sha256_rounds', 'sha256Rounds', None),
      ('num_shards', 'outputShards', None),
      ('bq_swa_streams', 'bqStorageWriteStreams', None),
      ('bq_trigger_sec', 'bqTriggeringFrequencySec', None),
      ('bq_file_loads_trigger_sec', 'bqFileLoadsTriggerSec', None),
      ('bq_auto_sharding', 'bqAutoSharding', None),
      ('hot_salt_factor', 'hotSaltFactor', None),
      ('iceberg_trigger_sec', 'icebergTriggeringFrequencySec', 'iceberg_trigger_sec'),
      ('dlq_rate', 'dlqRate', 'dlq_rate'),
      ('model', None, 'model_name'),
      ('model_uri', None, 'model_uri'),
      ('engine', None, 'engine'),
      ('max_new_tokens', None, 'max_new_tokens'),
      ('row_slice', None, 'row_slice'),
  ]
  for key, camel_name, snake_name in mapping:
    if key not in tp:
      continue
    flag_name = camel_name if use_camel_case else snake_name
    if flag_name:
      val = str(tp[key]).lower() if isinstance(tp[key], bool) else tp[key]
      if key == 'num_buckets' and scale != 'full':
        val = 16
      args.append(f'--{flag_name}={val}')

  if not use_camel_case and scale != 'full' and spec.topology in ('B14', 'S22'):
    args.append('--use_mock_model')

  return args


def required_datasets(specs: Sequence[BenchmarkSpec]) -> Dict[str, List[str]]:
  """Returns unique batch and streaming dataset IDs needed by the selected benchmarks."""
  batch_ds: List[str] = []
  streaming_ds: List[str] = []
  for s in specs:
    for d in s.datasets:
      if d in BATCH_DATASETS and d not in batch_ds:
        batch_ds.append(d)
      elif d in STREAMING_DATASETS and d not in streaming_ds:
        streaming_ds.append(d)
  return {'batch': batch_ds, 'streaming': streaming_ds}
