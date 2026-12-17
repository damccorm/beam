#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""Declarative catalog of all 102 instantiated Dataflow performance benchmarks.

Encodes every instantiated benchmark from "A Benchmark Suite for Watching
Dataflow Performance":
  - 47 Batch instantiated benchmarks (B1-I1 through B18-I2 across B1-B18)
  - 55 Streaming instantiated benchmarks (S1-I1 through S22-I2 across S1-S22)
  - 15 Batch datasets and 14 Streaming datasets
  - Pinned execution, VM/AutoVM, disk, connector, and per-topology defaults
"""

from dataclasses import dataclass
from dataclasses import field
from enum import Enum
import fnmatch
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Sequence
from typing import Tuple


class SuiteKind(str, Enum):
  BATCH = 'batch'
  STREAMING = 'streaming'


class SdkKind(str, Enum):
  JAVA = 'java'
  PYTHON = 'python'
  PYTHON_XLANG_JAVA = 'python_xlang_java'


class RunnerMode(str, Enum):
  RUNNER_V2 = 'runner_v2'
  RUNNER_V1 = 'runner_v1'


class ShuffleMode(str, Enum):
  SERVICE = 'service'
  WORKER_DISK = 'appliance'


class SchedulingMode(str, Enum):
  ON_DEMAND = 'on_demand'
  FLEXRS = 'flexrs'


class DeliveryMode(str, Enum):
  EXACTLY_ONCE = 'exactly_once'
  AT_LEAST_ONCE = 'at_least_once'


class StreamingIntent(str, Enum):
  CLASSIC = 'classic'
  LOW_COST = 'low_cost'
  LOW_LATENCY = 'low_latency'


class ConnectorKind(str, Enum):
  # Batch sources / sinks
  GCS_PARQUET = 'gcs_parquet'
  GCS_AVRO = 'gcs_avro'
  GCS_TEXT_CSV_JSON = 'gcs_text_csv_json'
  GCS_TFRECORD = 'gcs_tfrecord'
  GCS_WRITE_FILES = 'gcs_write_files'
  BQ_EXPORT_READ = 'bq_export_read'
  BQ_STORAGE_READ = 'bq_storage_read'
  BQ_FILE_LOADS = 'bq_file_loads'
  BQ_STORAGE_WRITE_BATCH = 'bq_storage_write_batch'
  BIGTABLE_SCAN = 'bigtable_scan'
  BIGTABLE_WRITE = 'bigtable_write'
  SORTED_BUCKET_IO = 'sorted_bucket_io'
  ICEBERG_READ = 'iceberg_read'
  ICEBERG_WRITE = 'iceberg_write'
  PUBSUB_BATCH_PUBLISH = 'pubsub_batch_publish'
  CUSTOM_DOFN_READ = 'custom_dofn_read'
  CUSTOM_DOFN_SINK = 'custom_dofn_sink'
  DLQ_SINK = 'dlq_sink'

  # Streaming sources / sinks
  PUBSUB_READ = 'pubsub_read'
  PUBSUB_WRITE = 'pubsub_write'
  KAFKA_READ_BALANCED = 'kafka_read_balanced'
  KAFKA_READ_OVERPARTITIONED = 'kafka_read_overpartitioned'
  KAFKA_WRITE_EOS = 'kafka_write_eos'
  GCS_FILE_WATCH = 'gcs_file_watch'
  BQ_PERIODIC_SIDE_INPUT = 'bq_periodic_side_input'
  SPANNER_CDC_READ = 'spanner_cdc_read'
  SPANNER_WRITE = 'spanner_write'
  BQ_SWA_EO = 'bq_swa_eo'
  BQ_SWA_ALO = 'bq_swa_alo'
  BQ_STREAMING_INSERTS = 'bq_streaming_inserts'
  BQ_STREAMING_FILE_LOADS = 'bq_streaming_file_loads'
  WINDOWED_GCS_WRITE_FILES = 'windowed_gcs_write_files'


@dataclass(frozen=True)
class AutoVmSpec:
  """AutoVM configuration matching the pinned defaults table."""
  families: Tuple[str, ...] = ()
  cpu_count: Optional[int] = None
  min_ram_gb: Optional[int] = None
  streaming_rightfitting: bool = False
  # Optional multi-pool rightfit hints (used by S22-I2: IO + ML pools).
  pool_hints: Tuple[Tuple[str, int, int], ...] = ()


@dataclass(frozen=True)
class WorkerPoolSpec:
  """Pinned VM shape, accelerator, disk, and worker pool sizing."""
  machine_type: Optional[str] = None
  auto_vm: Optional[AutoVmSpec] = None
  gpu_type: Optional[str] = None
  gpu_count: int = 0
  fixed_workers: Optional[int] = None
  min_workers: Optional[int] = None
  max_workers: Optional[int] = None
  initial_workers: Optional[int] = None
  disk_type: Optional[str] = None
  disk_size_gb: Optional[int] = None
  is_arm64: bool = False

  @property
  def is_autoscaling(self) -> bool:
    return self.fixed_workers is None

  def resolved_disk(self) -> Tuple[Optional[str], Optional[int]]:
    """Returns pinned boot disk type and size unless AutoVM leaves them unset."""
    if self.auto_vm is not None:
      return (None, None)
    if self.disk_type or self.disk_size_gb:
      return (self.disk_type, self.disk_size_gb)
    if self.machine_type:
      family = self.machine_type.split('-')[0]
      if family in ('n4', 'c4a', 'c4', 'n4d', 'c4d'):
        return ('hyperdisk-balanced', 100)
      return ('pd-ssd', 100)
    return (None, None)


@dataclass(frozen=True)
class DatasetSpec:
  """Deterministic dataset definition for batch materialization or streaming."""
  id: str
  name: str
  suite: SuiteKind
  description: str
  full_scale_bytes: int
  small_scale_bytes: int
  format: str
  params: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class BenchmarkSpec:
  """Zero-parameter specification of one instantiated Dataflow benchmark."""
  id: str
  topology: str
  topology_name: str
  suite: SuiteKind
  sdk: SdkKind
  sources: Tuple[ConnectorKind, ...]
  sinks: Tuple[ConnectorKind, ...]
  datasets: Tuple[str, ...]
  worker_pool: WorkerPoolSpec
  runner_mode: RunnerMode = RunnerMode.RUNNER_V2
  shuffle_mode: ShuffleMode = ShuffleMode.SERVICE
  scheduling_mode: SchedulingMode = SchedulingMode.ON_DEMAND
  delivery_mode: Optional[DeliveryMode] = None
  streaming_intent: Optional[StreamingIntent] = None
  wave_count: int = 1
  topology_params: Dict[str, Any] = field(default_factory=dict)
  rationale: str = ''

  def build_dataflow_flags(
      self,
      *,
      project: str,
      region: str,
      temp_location: str,
      staging_location: str,
      job_name: str,
      sdk_container_image: Optional[str] = None,
      sdk_location: Optional[str] = None,
      dataflow_worker_jar: Optional[str] = None,
      subnetwork: Optional[str] = None,
      scale: str = 'full',
      use_camel_case: bool = True,
  ) -> List[str]:
    """Generates exact Dataflow pipeline flags for Java (camelCase) or Python (snake_case)."""
    def opt(camel: str, snake: str, value: Any) -> str:
      key = camel if use_camel_case else snake
      return f'--{key}={value}'

    flags: List[str] = [
        opt('runner', 'runner', 'DataflowRunner'),
        opt('project', 'project', project),
        opt('region', 'region', region),
        opt('tempLocation', 'temp_location', temp_location),
        opt('stagingLocation', 'staging_location', staging_location),
        opt('jobName', 'job_name', job_name),
    ]
    if subnetwork:
      flags.append(opt('subnetwork', 'subnetwork', subnetwork))

    experiments: List[str] = []
    service_options: List[str] = []

    if self.suite == SuiteKind.STREAMING:
      flags.append('--streaming=true' if use_camel_case else '--streaming')
      experiments.append('enable_streaming_engine')
      if self.delivery_mode == DeliveryMode.AT_LEAST_ONCE:
        experiments.append('streaming_mode_at_least_once')
      else:
        experiments.append('streaming_mode_exactly_once')

      if self.streaming_intent == StreamingIntent.LOW_COST:
        service_options.append('streaming_engine_execution_intent=low_cost')
      elif self.streaming_intent == StreamingIntent.LOW_LATENCY:
        service_options.append('streaming_engine_execution_intent=low_latency')
    else:
      if self.runner_mode == RunnerMode.RUNNER_V2:
        experiments.extend(['use_runner_v2', 'use_unified_worker', 'beam_fn_api'])
      if self.shuffle_mode == ShuffleMode.SERVICE:
        experiments.append('shuffle_mode=service')
      else:
        experiments.append('shuffle_mode=appliance')
      if self.scheduling_mode == SchedulingMode.FLEXRS:
        flags.append(
            opt('flexRSGoal', 'flexrs_goal', 'COST_OPTIMIZED'))

    # Streaming always uses Runner v2 in this suite.
    if self.suite == SuiteKind.STREAMING and self.runner_mode == RunnerMode.RUNNER_V2:
      experiments.extend(['use_runner_v2', 'use_unified_worker', 'beam_fn_api'])

    pool = self.worker_pool
    worker_cap = None
    if scale == 'small':
      worker_cap = 1 if (pool.gpu_type and pool.gpu_count > 0) else 4
    elif scale == 'smoke':
      worker_cap = 1 if (pool.gpu_type and pool.gpu_count > 0) else 2

    def _cap(val: Optional[int]) -> Optional[int]:
      if val is None or worker_cap is None:
        return val
      return max(1, min(val, worker_cap))

    if pool.auto_vm is not None:
      avm = pool.auto_vm
      if avm.families:
        service_options.append(
            f"auto_vm_selection_machine_families={'|'.join(avm.families)}")
      if avm.cpu_count is not None:
        flags.append(opt('resourceHints', 'resource_hints', f'cpu_count={avm.cpu_count}'))
      if avm.min_ram_gb is not None:
        flags.append(opt('resourceHints', 'resource_hints', f'min_ram={avm.min_ram_gb}GB'))
      if avm.streaming_rightfitting:
        experiments.append('enable_streaming_rightfitting')
    else:
      if pool.machine_type:
        flags.append(
            opt('workerMachineType', 'machine_type', pool.machine_type))
      disk_type, disk_size_gb = pool.resolved_disk()
      if disk_size_gb and scale in ('small', 'smoke'):
        disk_size_gb = min(disk_size_gb, 100)
      if disk_type:
        disk_url = f'compute.googleapis.com/projects//zones//diskTypes/{disk_type}'
        flags.append(opt('workerDiskType', 'worker_disk_type', disk_url))
      if disk_size_gb:
        flags.append(opt('diskSizeGb', 'disk_size_gb', disk_size_gb))

    if pool.gpu_type and pool.gpu_count > 0:
      service_options.append(
          f'worker_accelerator=type:{pool.gpu_type};count:{pool.gpu_count};install-nvidia-driver')

    if self.scheduling_mode == SchedulingMode.FLEXRS:
      # Dataflow FlexRS requires omitting --autoscalingAlgorithm / --autoscaling_algorithm.
      max_w = _cap(pool.fixed_workers if pool.fixed_workers is not None else pool.max_workers)
      init_w = _cap(pool.initial_workers)
      if init_w is not None and max_w is not None and init_w > max_w:
        init_w = max_w
      if init_w is not None:
        flags.append(opt('numWorkers', 'num_workers', init_w))
      if max_w is not None:
        flags.append(opt('maxNumWorkers', 'max_num_workers', max_w))
    elif pool.fixed_workers is not None:
      flags.append(opt('autoscalingAlgorithm', 'autoscaling_algorithm', 'NONE'))
      flags.append(opt('numWorkers', 'num_workers', _cap(pool.fixed_workers)))
    else:
      flags.append(
          opt('autoscalingAlgorithm', 'autoscaling_algorithm', 'THROUGHPUT_BASED'))
      init_w = _cap(pool.initial_workers)
      max_w = _cap(pool.max_workers)
      min_w = _cap(pool.min_workers)
      if min_w is not None and max_w is not None and min_w > max_w:
        min_w = max_w
      if init_w is not None and max_w is not None and init_w > max_w:
        init_w = max_w
      if init_w is not None:
        flags.append(opt('numWorkers', 'num_workers', init_w))
      if max_w is not None:
        flags.append(opt('maxNumWorkers', 'max_num_workers', max_w))
      if min_w is not None:
        service_options.append(f'min_num_workers={min_w}')

    if sdk_container_image:
      flags.append(
          opt('sdkContainerImage', 'sdk_container_image', sdk_container_image))
    if not use_camel_case:
      if sdk_container_image:
        flags.append('--sdk_location=container')
      elif sdk_location:
        flags.append(f'--sdk_location={sdk_location}')
    if dataflow_worker_jar and use_camel_case and self.runner_mode == RunnerMode.RUNNER_V1:
      flags.append(f'--dataflowWorkerJar={dataflow_worker_jar}')

    # Deduplicate preserving order.
    dedup_exp = list(dict.fromkeys(experiments))
    dedup_svc = list(dict.fromkeys(service_options))
    if dedup_exp:
      if use_camel_case:
        flags.append(f"--experiments={','.join(dedup_exp)}")
      else:
        for exp in dedup_exp:
          flags.append(f'--experiments={exp}')
    if dedup_svc:
      if use_camel_case:
        flags.append(f"--dataflowServiceOptions={','.join(dedup_svc)}")
      else:
        for svc in dedup_svc:
          flags.append(f'--dataflow_service_options={svc}')

    return flags


# ---------------------------------------------------------------------------
# Pinned Datasets (15 Batch + 14 Streaming = 29 datasets)
# ---------------------------------------------------------------------------

BATCH_DATASETS: Dict[str, DatasetSpec] = {
    'tpcds_sf300': DatasetSpec(
        id='tpcds_sf300',
        name='TPC-DS SF300 Multi-Table (300 GB)',
        suite=SuiteKind.BATCH,
        description=(
            'TPC-DS SF300 star-schema (store_sales 120 GB, web_sales 60 GB, '
            'catalog_sales 60 GB, customer 500 MB, item 20 MB) with 0.5% DLQ '
            'malformed rows in web_sales across GCS Parquet, Iceberg, and BQ.'),
        full_scale_bytes=300 * 1024**3,
        small_scale_bytes=64 * 1024**2,
        format='parquet',
        params={
            'store_sales_gb': 120,
            'web_sales_gb': 60,
            'catalog_sales_gb': 60,
            'customer_mb': 500,
            'item_mb': 20,
            'dlq_rate': 0.005,
        },
    ),
    'many_small_files_csv': DatasetSpec(
        id='many_small_files_csv',
        name='Many-Small-Files CSV (100 GB, 50k shards)',
        suite=SuiteKind.BATCH,
        description='50,000 uncompressed CSV files x 2 MB each (100M x 1 KB).',
        full_scale_bytes=100 * 1024**3,
        small_scale_bytes=16 * 1024**2,
        format='csv',
        params={'num_shards': 50000, 'small_shards': 200, 'record_bytes': 1024},
    ),
    'micro_batch_parquet': DatasetSpec(
        id='micro_batch_parquet',
        name='Micro-Batch Parquet Partition (100 MB, 10-job wave)',
        suite=SuiteKind.BATCH,
        description='Single 100 MB GCS Parquet file (100k x 1 KB) in 10-job wave.',
        full_scale_bytes=100 * 1024**2,
        small_scale_bytes=4 * 1024**2,
        format='parquet',
        params={'records': 100000, 'small_records': 4000, 'wave_jobs': 10},
    ),
    'synthetic_uniform_kv': DatasetSpec(
        id='synthetic_uniform_kv',
        name='Synthetic Uniform KV (100 GB, 10M keys)',
        suite=SuiteKind.BATCH,
        description=(
            '100M records (64 B key, 1 KB value) uniformly over 10M keys in '
            '1,000 x 100 MB Snappy Avro shards; deterministic 94/5/1 RPC split.'),
        full_scale_bytes=100 * 1024**3,
        small_scale_bytes=32 * 1024**2,
        format='avro',
        params={'records': 100_000_000, 'keys': 10_000_000, 'shards': 1000},
    ),
    'synthetic_hotkey_skewed_kv': DatasetSpec(
        id='synthetic_hotkey_skewed_kv',
        name='Synthetic Hotkey-Skewed KV (100 GB, 90% on 100 keys)',
        suite=SuiteKind.BATCH,
        description='100M records routing 90% onto 100 hot keys and 10% across 10M keys.',
        full_scale_bytes=100 * 1024**3,
        small_scale_bytes=32 * 1024**2,
        format='avro',
        params={'records': 100_000_000, 'hot_keys': 100, 'hot_ratio': 0.90, 'cold_keys': 10_000_000},
    ),
    'synthetic_giant_value_blobs': DatasetSpec(
        id='synthetic_giant_value_blobs',
        name='Synthetic Giant-Value Blobs (100 GB, 1-50 MB values)',
        suite=SuiteKind.BATCH,
        description='10,000 records across 1,000 keys with 1-50 MB values (mean 10 MB).',
        full_scale_bytes=100 * 1024**3,
        small_scale_bytes=64 * 1024**2,
        format='avro',
        params={'records': 10_000, 'keys': 1_000, 'min_mb': 1, 'max_mb': 50, 'mean_mb': 10},
    ),
    'synthetic_dedup_corpus': DatasetSpec(
        id='synthetic_dedup_corpus',
        name='Synthetic High-Cardinality Dedup Corpus (250 GB)',
        suite=SuiteKind.BATCH,
        description='250M x 1 KB docs (15% exact dups, 10% LSH near-dups Zipf 1.2) in 2,500 binary shards.',
        full_scale_bytes=250 * 1024**3,
        small_scale_bytes=32 * 1024**2,
        format='binary_manifest',
        params={'records': 250_000_000, 'shards': 2500, 'exact_dup_rate': 0.15, 'lsh_dup_rate': 0.10},
    ),
    'synthetic_media_dicom_blobs': DatasetSpec(
        id='synthetic_media_dicom_blobs',
        name='Synthetic Media / DICOM Blob Corpus (200 GB, 100k blobs)',
        suite=SuiteKind.BATCH,
        description='100k binary blobs (100 KB-50 MB, mean 2 MB) + JSONL manifest (1% corrupt DLQ, 100x CPU variance).',
        full_scale_bytes=200 * 1024**3,
        small_scale_bytes=32 * 1024**2,
        format='jsonl_blob_manifest',
        params={'blobs': 100_000, 'dlq_rate': 0.01, 'min_cpu_ms': 50, 'max_cpu_ms': 5000},
    ),
    'bigtable_entities_and_avro_signals': DatasetSpec(
        id='bigtable_entities_and_avro_signals',
        name='Cloud Bigtable Entities (100 GB) + Avro Signals (100 GB)',
        suite=SuiteKind.BATCH,
        description='100 GB Bigtable table (10M x 10 KB rows on 10-node SSD) + 100 GB Avro signals.',
        full_scale_bytes=200 * 1024**3,
        small_scale_bytes=32 * 1024**2,
        format='bigtable+avro',
        params={'entity_rows': 10_000_000, 'signal_rows': 100_000_000, 'bt_nodes': 10},
    ),
    'presorted_smb_256': DatasetSpec(
        id='presorted_smb_256',
        name='Pre-Sorted 256-Bucket SMB (200 GB, 3x Avro)',
        suite=SuiteKind.BATCH,
        description='Three pre-bucketed key-sorted Avro tables (100+60+40 GB) in 256 buckets + 200 MB lookup.',
        full_scale_bytes=200 * 1024**3,
        small_scale_bytes=32 * 1024**2,
        format='smb_avro',
        params={'num_buckets': 256, 'lookup_mb': 200},
    ),
    'kaggle_criteo_scaled': DatasetSpec(
        id='kaggle_criteo_scaled',
        name='Kaggle Criteo Scaled (150 GB, 750M rows)',
        suite=SuiteKind.BATCH,
        description='750M labeled ad-click rows (1 label + 13 int + 26 cat) in TFRecord GZIP and Parquet Snappy.',
        full_scale_bytes=150 * 1024**3,
        small_scale_bytes=32 * 1024**2,
        format='tfrecord+parquet',
        params={
            'rows': 750_000_000,
            'seed_uri': 'gs://apache-beam-ml/datasets/cloudml/criteo/10gb/train.txt',
        },
    ),
    'bloom_join_parquet': DatasetSpec(
        id='bloom_join_parquet',
        name='Skewed Fact + Selective Dim Bloom-Join (210 GB Parquet)',
        suite=SuiteKind.BATCH,
        description='200 GB fact + 10 GB dim (5% match rate) collapsing post-join to 100 heavy keys.',
        full_scale_bytes=210 * 1024**3,
        small_scale_bytes=32 * 1024**2,
        format='parquet',
        params={'fact_rows': 200_000_000, 'dim_keys': 10_000_000, 'match_rate': 0.05, 'heavy_keys': 100},
    ),
    'rmat_graph_edges': DatasetSpec(
        id='rmat_graph_edges',
        name='Synthetic R-MAT Graph Edge List (150 GB, 2B edges)',
        suite=SuiteKind.BATCH,
        description='Power-law R-MAT graph (a=0.57,b=0.19,c=0.19,d=0.05) with 2B edges across 100M vertices.',
        full_scale_bytes=150 * 1024**3,
        small_scale_bytes=32 * 1024**2,
        format='parquet',
        params={'edges': 2_000_000_000, 'vertices': 100_000_000, 'rounds': 12},
    ),
    'imagenet_1m_jpegs': DatasetSpec(
        id='imagenet_1m_jpegs',
        name='ImageNet 1M Validation Images (20x ImageNet 50k, 134 GB JPEG)',
        suite=SuiteKind.BATCH,
        description='20x deterministic replication of ImageNet 50k JPEGs + JSONL URI manifest (1% corrupt DLQ).',
        full_scale_bytes=134 * 1024**3,
        small_scale_bytes=32 * 1024**2,
        format='jsonl_uri_manifest',
        params={
            'replication': 20,
            'dlq_rate': 0.01,
            'seed_uri': 'gs://apache-beam-ml/testing/inputs/it_imagenet_validation_inputs.txt',
        },
    ),
    'sentences_2m_nlp': DatasetSpec(
        id='sentences_2m_nlp',
        name='Sentences 2M NLP Corpus (40x Sentences 50k, 400 MB)',
        suite=SuiteKind.BATCH,
        description='40x replication of Sentences 50k English corpus in BigQuery (0.5% malformed DLQ).',
        full_scale_bytes=400 * 1024**2,
        small_scale_bytes=8 * 1024**2,
        format='bigquery',
        params={
            'replication': 40,
            'dlq_rate': 0.005,
            'seed_uri': 'gs://apache-beam-ml/testing/inputs/sentences_50k.txt',
        },
    ),
}

STREAMING_DATASETS: Dict[str, DatasetSpec] = {
    'low_rate_1mbps': DatasetSpec(
        id='low_rate_1mbps',
        name='Low-Rate Event Stream (1 MB/s, <1 VM FYI)',
        suite=SuiteKind.STREAMING,
        description='1 KB @ 1k msg/s (1 MB/s steady) across 1k uniform keys.',
        full_scale_bytes=1 * 1024**2,
        small_scale_bytes=256 * 1024,
        format='event_stream',
        params={'payload_bytes': 1024, 'rate_mps': 1_000, 'num_keys': 1_000, 'pattern': 'steady'},
    ),
    'uniform_1kb_110mbps': DatasetSpec(
        id='uniform_1kb_110mbps',
        name='Synthetic 1 KB Uniform Stream (110 MB/s, 50k keys)',
        suite=SuiteKind.STREAMING,
        description='1 KB @ 110k msg/s (110 MB/s steady) across 50k uniform keys.',
        full_scale_bytes=110 * 1024**2,
        small_scale_bytes=2 * 1024**2,
        format='event_stream',
        params={'payload_bytes': 1024, 'rate_mps': 110_000, 'num_keys': 50_000, 'pattern': 'steady'},
    ),
    'hotkey_skewed_1kb_110mbps': DatasetSpec(
        id='hotkey_skewed_1kb_110mbps',
        name='Synthetic 1 KB Hotkey-Skewed Stream (110 MB/s, 90% on 100 keys)',
        suite=SuiteKind.STREAMING,
        description='1 KB @ 110k msg/s routing 90% to 100 hot keys and 10% across 1M cold keys.',
        full_scale_bytes=110 * 1024**2,
        small_scale_bytes=2 * 1024**2,
        format='event_stream',
        params={
            'payload_bytes': 1024,
            'rate_mps': 110_000,
            'hot_keys': 100,
            'hot_ratio': 0.90,
            'cold_keys': 1_000_000,
            'pattern': 'steady',
        },
    ),
    'cold_key_1kb_110mbps': DatasetSpec(
        id='cold_key_1kb_110mbps',
        name='Synthetic 1 KB Cold-Key Stream (110 MB/s, 50M keys)',
        suite=SuiteKind.STREAMING,
        description='1 KB @ 110k msg/s across 50M uniform keys (~12% dup in 60s TTL).',
        full_scale_bytes=110 * 1024**2,
        small_scale_bytes=2 * 1024**2,
        format='event_stream',
        params={'payload_bytes': 1024, 'rate_mps': 110_000, 'num_keys': 50_000_000, 'pattern': 'steady'},
    ),
    'late_event_1kb_110mbps': DatasetSpec(
        id='late_event_1kb_110mbps',
        name='Synthetic 1 KB Late-Event Stream (110 MB/s, 15% late)',
        suite=SuiteKind.STREAMING,
        description='1 KB @ 110k msg/s across 2M keys with 15% events 1-5m behind watermark.',
        full_scale_bytes=110 * 1024**2,
        small_scale_bytes=2 * 1024**2,
        format='event_stream',
        params={
            'payload_bytes': 1024,
            'rate_mps': 110_000,
            'num_keys': 2_000_000,
            'late_ratio': 0.15,
            'late_min_sec': 60,
            'late_max_sec': 300,
            'pattern': 'steady',
        },
    ),
    'spiky_1kb_70_220mbps': DatasetSpec(
        id='spiky_1kb_70_220mbps',
        name='Synthetic 1 KB Spiky Stream (70/220 MB/s step bursts)',
        suite=SuiteKind.STREAMING,
        description='1 KB across 200k keys: 10m @ 70k msg/s alternating with 5m @ 220k msg/s.',
        full_scale_bytes=120 * 1024**2,
        small_scale_bytes=2 * 1024**2,
        format='event_stream',
        params={
            'payload_bytes': 1024,
            'low_rate_mps': 70_000,
            'high_rate_mps': 220_000,
            'low_mins': 10,
            'high_mins': 5,
            'num_keys': 200_000,
            'pattern': 'square_wave',
        },
    ),
    'high_qps_500b_108mbps': DatasetSpec(
        id='high_qps_500b_108mbps',
        name='Synthetic 500 B High-QPS Stream (108 MB/s, 216k/s)',
        suite=SuiteKind.STREAMING,
        description='500 B @ 216k msg/s (108 MB/s steady) across 1k uniform keys.',
        full_scale_bytes=108 * 1024**2,
        small_scale_bytes=2 * 1024**2,
        format='event_stream',
        params={'payload_bytes': 500, 'rate_mps': 216_000, 'num_keys': 1_000, 'pattern': 'steady'},
    ),
    'large_payload_16kb_112mbps': DatasetSpec(
        id='large_payload_16kb_112mbps',
        name='Synthetic 16 KB Large-Payload Stream (112 MB/s, 7k/s)',
        suite=SuiteKind.STREAMING,
        description='16 KB @ 7k msg/s (112 MB/s steady) across 500k uniform keys.',
        full_scale_bytes=112 * 1024**2,
        small_scale_bytes=2 * 1024**2,
        format='event_stream',
        params={'payload_bytes': 16384, 'rate_mps': 7_000, 'num_keys': 500_000, 'pattern': 'steady'},
    ),
    'sinusoidal_4kb_60_180mbps': DatasetSpec(
        id='sinusoidal_4kb_60_180mbps',
        name='Synthetic 4 KB Sinusoidal Stream (60-180 MB/s, 60m period)',
        suite=SuiteKind.STREAMING,
        description='4 KB across 500k keys oscillating 15k-45k msg/s on a 60-minute sine wave.',
        full_scale_bytes=120 * 1024**2,
        small_scale_bytes=2 * 1024**2,
        format='event_stream',
        params={
            'payload_bytes': 4096,
            'min_rate_mps': 15_000,
            'max_rate_mps': 45_000,
            'period_mins': 60,
            'num_keys': 500_000,
            'pattern': 'sine_wave',
        },
    ),
    'replayed_sentences_50k': DatasetSpec(
        id='replayed_sentences_50k',
        name='Replayed Sentences 50k Stream (45k msg/s)',
        suite=SuiteKind.STREAMING,
        description='Continuous looped replay of Sentences 50k at 45k msg/s (0.5% malformed DLQ).',
        full_scale_bytes=9 * 1024**2,
        small_scale_bytes=512 * 1024,
        format='corpus_replay',
        params={
            'rate_mps': 45_000,
            'dlq_rate': 0.005,
            'seed_uri': 'gs://apache-beam-ml/testing/inputs/sentences_50k.txt',
        },
    ),
    'replayed_imagenet_50k_uris': DatasetSpec(
        id='replayed_imagenet_50k_uris',
        name='Replayed ImageNet 50k URI Stream (750 msg/s)',
        suite=SuiteKind.STREAMING,
        description='Continuous looped replay of ImageNet 50k GCS JPEG URIs at 750 msg/s (1% corrupt DLQ).',
        full_scale_bytes=103 * 1024**2,
        small_scale_bytes=512 * 1024,
        format='corpus_replay',
        params={
            'rate_mps': 750,
            'dlq_rate': 0.01,
            'seed_uri': 'gs://apache-beam-ml/testing/inputs/it_imagenet_validation_inputs.txt',
        },
    ),
    'gcs_microbatch_file_stream': DatasetSpec(
        id='gcs_microbatch_file_stream',
        name='Continuous GCS Micro-Batch File Stream (100 MB/s, 10s cadence)',
        suite=SuiteKind.STREAMING,
        description='20 x 50 MB uncompressed JSONL files dropped every 10s into watched GCS prefix.',
        full_scale_bytes=100 * 1024**2,
        small_scale_bytes=2 * 1024**2,
        format='gcs_jsonl_drops',
        params={'files_per_drop': 20, 'file_mb': 50, 'cadence_sec': 10},
    ),
    'spanner_cdc_mutation_stream': DatasetSpec(
        id='spanner_cdc_mutation_stream',
        name='Synthetic Spanner CDC Mutation Stream (100 MB/s, 30 nodes)',
        suite=SuiteKind.STREAMING,
        description='10k mutations/s of 10 KB rows (50% ins / 40% upd / 10% del) on 30-node Spanner.',
        full_scale_bytes=100 * 1024**2,
        small_scale_bytes=1 * 1024**2,
        format='spanner_cdc',
        params={'rate_mps': 10_000, 'row_bytes': 10240, 'spanner_nodes': 30},
    ),
    'periodic_reference_lookup': DatasetSpec(
        id='periodic_reference_lookup',
        name='Periodic Reference Lookup Table (100 MB, 3m refresh)',
        suite=SuiteKind.STREAMING,
        description='100 MB BigQuery table (100k x 1 KB rows) refreshed every 3 minutes via PeriodicImpulse.',
        full_scale_bytes=100 * 1024**2,
        small_scale_bytes=2 * 1024**2,
        format='bigquery_lookup',
        params={'rows': 100_000, 'row_bytes': 1024, 'refresh_sec': 180},
    ),
}

ALL_DATASETS: Dict[str, DatasetSpec] = {**BATCH_DATASETS, **STREAMING_DATASETS}


# ---------------------------------------------------------------------------
# Helper constructors for concise, readable pool specs
# ---------------------------------------------------------------------------

def _fixed(
    machine_type: str,
    workers: int,
    *,
    gpu_type: Optional[str] = None,
    gpu_count: int = 0,
    disk_type: Optional[str] = None,
    disk_size_gb: Optional[int] = None,
    is_arm64: bool = False,
) -> WorkerPoolSpec:
  return WorkerPoolSpec(
      machine_type=machine_type,
      fixed_workers=workers,
      gpu_type=gpu_type,
      gpu_count=gpu_count,
      disk_type=disk_type,
      disk_size_gb=disk_size_gb,
      is_arm64=is_arm64,
  )


def _auto(
    machine_type: str,
    min_w: int,
    max_w: int,
    init_w: int,
    *,
    gpu_type: Optional[str] = None,
    gpu_count: int = 0,
) -> WorkerPoolSpec:
  return WorkerPoolSpec(
      machine_type=machine_type,
      min_workers=min_w,
      max_workers=max_w,
      initial_workers=init_w,
      gpu_type=gpu_type,
      gpu_count=gpu_count,
  )


# ---------------------------------------------------------------------------
# All 47 Batch Instantiated Benchmarks (B1-I1 .. B18-I2)
# ---------------------------------------------------------------------------

BATCH_BENCHMARKS: Tuple[BenchmarkSpec, ...] = (
    # B1 - Map-only analytical pass-through (6 rows)
    BenchmarkSpec(
        id='B1-I1',
        topology='B1',
        topology_name='B1 - Map-only analytical pass-through',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('tpcds_sf300',),
        worker_pool=_fixed('n4-standard-4', 16),
        topology_params={'table': 'store_sales', 'output_format': 'parquet'},
        rationale='Canonical zero-shuffle Parquet scan and WriteFiles baseline (x86 Gen4 Java).',
    ),
    BenchmarkSpec(
        id='B1-I2',
        topology='B1',
        topology_name='B1 - Map-only analytical pass-through',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('tpcds_sf300',),
        worker_pool=_fixed('n4-standard-4', 16),
        topology_params={'table': 'store_sales', 'output_format': 'parquet'},
        rationale='Single-variable Python FnAPI and pyarrow Parquet A/B against B1-I1.',
    ),
    BenchmarkSpec(
        id='B1-I3',
        topology='B1',
        topology_name='B1 - Map-only analytical pass-through',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.BQ_STORAGE_READ,),
        sinks=(ConnectorKind.BQ_FILE_LOADS,),
        datasets=('tpcds_sf300',),
        worker_pool=_fixed('n4-standard-4', 16),
        topology_params={'table': 'store_sales'},
        rationale='Zero-shuffle BigQuery Storage Read API into GCS-staged File Loads baseline.',
    ),
    BenchmarkSpec(
        id='B1-I4',
        topology='B1',
        topology_name='B1 - Map-only analytical pass-through',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.BQ_STORAGE_READ,),
        sinks=(ConnectorKind.BQ_STORAGE_WRITE_BATCH,),
        datasets=('tpcds_sf300',),
        worker_pool=_fixed('n4-standard-4', 16),
        topology_params={'table': 'store_sales'},
        rationale='Single-variable Java Storage Write API vs. File Loads sink A/B against B1-I3.',
    ),
    BenchmarkSpec(
        id='B1-I5',
        topology='B1',
        topology_name='B1 - Map-only analytical pass-through',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.ICEBERG_READ,),
        sinks=(ConnectorKind.ICEBERG_WRITE,),
        datasets=('tpcds_sf300',),
        worker_pool=_fixed('n4-standard-4', 16),
        topology_params={'table': 'store_sales'},
        rationale='Single-variable Managed Iceberg scan/commit vs. raw Parquet A/B against B1-I1.',
    ),
    BenchmarkSpec(
        id='B1-I6',
        topology='B1',
        topology_name='B1 - Map-only analytical pass-through',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.BQ_FILE_LOADS,),
        datasets=('micro_batch_parquet',),
        worker_pool=WorkerPoolSpec(auto_vm=AutoVmSpec(), fixed_workers=1),
        wave_count=10,
        topology_params={'table': 'micro_batch', 'wave_tables': 10},
        rationale='Explicit <1 GB FYI exception surfacing default AutoVM boot/teardown floor (10-job wave).',
    ),

    # B2 - Single-hop raw grouping (GroupByKey) (6 rows)
    BenchmarkSpec(
        id='B2-I1',
        topology='B2',
        topology_name='B2 - Single-hop raw grouping (GroupByKey)',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_AVRO,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('synthetic_uniform_kv',),
        worker_pool=_fixed('n4-standard-4', 16),
        topology_params={'output_format': 'avro'},
        rationale='Unreduced uniform single-hop GroupByKey shuffle and coder throughput control.',
    ),
    BenchmarkSpec(
        id='B2-I2',
        topology='B2',
        topology_name='B2 - Single-hop raw grouping (GroupByKey)',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.BQ_EXPORT_READ,),
        sinks=(ConnectorKind.BQ_FILE_LOADS,),
        datasets=('tpcds_sf300',),
        worker_pool=_fixed('n4-standard-4', 16),
        topology_params={'table': 'store_sales'},
        rationale='BigQuery EXPORT to BigQuery File Loads raw GroupByKey shuffle.',
    ),
    BenchmarkSpec(
        id='B2-I3',
        topology='B2',
        topology_name='B2 - Single-hop raw grouping (GroupByKey)',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.PYTHON_XLANG_JAVA,
        sources=(ConnectorKind.BQ_STORAGE_READ,),
        sinks=(ConnectorKind.BQ_STORAGE_WRITE_BATCH,),
        datasets=('tpcds_sf300',),
        worker_pool=_fixed('n4-standard-4', 16),
        topology_params={'table': 'store_sales'},
        rationale='Python BigQuery Storage Read to xlang Storage Write API single-hop GroupByKey.',
    ),
    BenchmarkSpec(
        id='B2-I4',
        topology='B2',
        topology_name='B2 - Single-hop raw grouping (GroupByKey)',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.BIGTABLE_SCAN,),
        sinks=(ConnectorKind.BIGTABLE_WRITE,),
        datasets=('bigtable_entities_and_avro_signals',),
        worker_pool=_fixed('n4-highmem-8', 16),
        rationale='Bigtable-to-Bigtable single-hop GroupByKey scan, re-group, and throttled mutation write.',
    ),
    BenchmarkSpec(
        id='B2-I5',
        topology='B2',
        topology_name='B2 - Single-hop raw grouping (GroupByKey)',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_AVRO,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('synthetic_hotkey_skewed_kv',),
        worker_pool=_fixed('n4-highmem-8', 16),
        topology_params={'output_format': 'avro'},
        rationale='Isolates raw GBK dynamic hotkey detection and tail stragglers.',
    ),
    BenchmarkSpec(
        id='B2-I6',
        topology='B2',
        topology_name='B2 - Single-hop raw grouping (GroupByKey)',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_AVRO,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('synthetic_giant_value_blobs',),
        worker_pool=_fixed('n4-highmem-8', 16),
        topology_params={'output_format': 'avro'},
        rationale='Forces Shuffle Service Colossus flushing and large FnAPI/coder buffers.',
    ),

    # B3 - Single-hop combining (Combine.perKey) (5 rows)
    BenchmarkSpec(
        id='B3-I1',
        topology='B3',
        topology_name='B3 - Single-hop combining (Combine.perKey)',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_AVRO,),
        sinks=(ConnectorKind.BQ_FILE_LOADS,),
        datasets=('synthetic_uniform_kv',),
        worker_pool=_fixed('n4-standard-4', 16),
        topology_params={'hot_key_fanout': 0},
        rationale='Avro-to-BigQuery lifted Combine.perKey isolating pre-aggregation shuffle reduction.',
    ),
    BenchmarkSpec(
        id='B3-I2',
        topology='B3',
        topology_name='B3 - Single-hop combining (Combine.perKey)',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_AVRO,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('synthetic_hotkey_skewed_kv',),
        worker_pool=_fixed('n4-highmem-8', 16),
        topology_params={'hot_key_fanout': 32, 'output_format': 'avro'},
        rationale='Single-variable skewed combiner lifting + withHotKeyFanout(32) speedup vs. B2-I5.',
    ),
    BenchmarkSpec(
        id='B3-I3',
        topology='B3',
        topology_name='B3 - Single-hop combining (Combine.perKey)',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.BQ_STORAGE_WRITE_BATCH,),
        datasets=('tpcds_sf300',),
        worker_pool=_fixed('n4-standard-4', 16),
        topology_params={'table': 'store_sales', 'hot_key_fanout': 0},
        rationale='Parquet-to-BigQuery Storage Write API columnar scan, lifted Combine.perKey, gRPC write.',
    ),
    BenchmarkSpec(
        id='B3-I4',
        topology='B3',
        topology_name='B3 - Single-hop combining (Combine.perKey)',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.ICEBERG_WRITE,),
        datasets=('tpcds_sf300',),
        worker_pool=_fixed('n4-standard-4', 16),
        topology_params={'table': 'store_sales', 'hot_key_fanout': 0},
        rationale='Parquet-to-Iceberg columnar scan, lifted Combine.perKey, and Managed Iceberg commit.',
    ),
    BenchmarkSpec(
        id='B3-I5',
        topology='B3',
        topology_name='B3 - Single-hop combining (Combine.perKey)',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_TEXT_CSV_JSON,),
        sinks=(ConnectorKind.ICEBERG_WRITE,),
        datasets=('many_small_files_csv',),
        worker_pool=_fixed('n4-standard-4', 16),
        topology_params={'hot_key_fanout': 0},
        rationale='CSV-to-Iceberg 50k-shard TextIO listing/parse, lifted Combine.perKey, Managed Iceberg.',
    ),

    # B4 - 5-hop serial shuffle and secondary sort (1 row)
    BenchmarkSpec(
        id='B4-I1',
        topology='B4',
        topology_name='B4 - 5-hop serial shuffle and secondary sort',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_AVRO,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('synthetic_uniform_kv',),
        worker_pool=_fixed('n4-standard-4', 16),
        topology_params={'top_k': 10, 'output_format': 'avro'},
        rationale='Fixed-pool 5-stage serial shuffle barrier, SortValues, and Top.perKey(10) baseline.',
    ),

    # B5 - Deep multi-stage high-cardinality self-dedup (Exact + LSH) (2 rows)
    BenchmarkSpec(
        id='B5-I1',
        topology='B5',
        topology_name='B5 - Deep multi-stage high-cardinality self-dedup (Exact + LSH)',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.CUSTOM_DOFN_READ,),
        sinks=(ConnectorKind.CUSTOM_DOFN_SINK,),
        datasets=('synthetic_dedup_corpus',),
        worker_pool=_auto('n4-highmem-8', 16, 64, 32),
        topology_params={'minhash_size': 128, 'lsh_bands': 16, 'lsh_rows_per_band': 8},
        rationale='Java 12-stage Exact + LSH dedup stressing StateBackedIterables and CoGBK joins.',
    ),
    BenchmarkSpec(
        id='B5-I2',
        topology='B5',
        topology_name='B5 - Deep multi-stage high-cardinality self-dedup (Exact + LSH)',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.CUSTOM_DOFN_READ,),
        sinks=(ConnectorKind.CUSTOM_DOFN_SINK,),
        datasets=('synthetic_dedup_corpus',),
        worker_pool=_auto('n4-highmem-8', 16, 64, 32),
        topology_params={'minhash_size': 128, 'lsh_bands': 16, 'lsh_rows_per_band': 8},
        rationale='Single-variable Python deep dedup A/B against B5-I1.',
    ),

    # B6 - Compute-bound variable-cost processing grid (2 rows)
    BenchmarkSpec(
        id='B6-I1',
        topology='B6',
        topology_name='B6 - Compute-bound variable-cost processing grid',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.GCS_TEXT_CSV_JSON, ConnectorKind.CUSTOM_DOFN_READ),
        sinks=(ConnectorKind.CUSTOM_DOFN_SINK, ConnectorKind.GCS_WRITE_FILES, ConnectorKind.DLQ_SINK),
        datasets=('synthetic_media_dicom_blobs',),
        worker_pool=_auto('n4-standard-8', 16, 64, 32),
        scheduling_mode=SchedulingMode.ON_DEMAND,
        rationale='Canonical Python compute-bound blob grid with 100x per-item CPU skew behind Reshuffle.',
    ),
    BenchmarkSpec(
        id='B6-I2',
        topology='B6',
        topology_name='B6 - Compute-bound variable-cost processing grid',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.GCS_TEXT_CSV_JSON, ConnectorKind.CUSTOM_DOFN_READ),
        sinks=(ConnectorKind.CUSTOM_DOFN_SINK, ConnectorKind.GCS_WRITE_FILES, ConnectorKind.DLQ_SINK),
        datasets=('synthetic_media_dicom_blobs',),
        worker_pool=_auto('n4-standard-8', 16, 64, 32),
        scheduling_mode=SchedulingMode.FLEXRS,
        rationale='Single-variable FlexRS Spot preemption recovery and cost A/B against B6-I1.',
    ),

    # B7 - Deep multi-join analytical DAG (4 rows)
    BenchmarkSpec(
        id='B7-I1',
        topology='B7',
        topology_name='B7 - Deep multi-join analytical DAG',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.GCS_WRITE_FILES, ConnectorKind.BQ_FILE_LOADS),
        datasets=('tpcds_sf300',),
        worker_pool=_auto('n4-highmem-16', 8, 48, 16),
        runner_mode=RunnerMode.RUNNER_V2,
        topology_params={'output_format': 'parquet'},
        rationale='Dominant deep multi-join analytical DAG on Runner v2 HighMem.',
    ),
    BenchmarkSpec(
        id='B7-I2',
        topology='B7',
        topology_name='B7 - Deep multi-join analytical DAG',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.GCS_WRITE_FILES, ConnectorKind.BQ_FILE_LOADS),
        datasets=('tpcds_sf300',),
        worker_pool=_auto('n4-highmem-16', 8, 48, 16),
        runner_mode=RunnerMode.RUNNER_V1,
        topology_params={'output_format': 'parquet'},
        rationale='Single-variable Runner v1 vs. Runner v2 deep-DAG comparison against B7-I1.',
    ),
    BenchmarkSpec(
        id='B7-I3',
        topology='B7',
        topology_name='B7 - Deep multi-join analytical DAG',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.GCS_WRITE_FILES, ConnectorKind.BQ_FILE_LOADS),
        datasets=('tpcds_sf300',),
        worker_pool=_auto('n4-highmem-16', 8, 48, 16),
        topology_params={'output_format': 'parquet'},
        rationale='Single-variable Python vs. Java deep multi-join DAG A/B against B7-I1.',
    ),
    BenchmarkSpec(
        id='B7-I4',
        topology='B7',
        topology_name='B7 - Deep multi-join analytical DAG',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.GCS_WRITE_FILES, ConnectorKind.BQ_FILE_LOADS),
        datasets=('tpcds_sf300',),
        worker_pool=WorkerPoolSpec(
            auto_vm=AutoVmSpec(families=('n4', 'n4d'), cpu_count=16, min_ram_gb=128),
            min_workers=8,
            max_workers=48,
            initial_workers=16,
        ),
        topology_params={'output_format': 'parquet'},
        rationale='Single-variable Batch AutoVM vs. pinned n4-highmem-16 A/B against B7-I1.',
    ),

    # B8 - Shallow multi-way CoGroupByKey join (3 rows)
    BenchmarkSpec(
        id='B8-I1',
        topology='B8',
        topology_name='B8 - Shallow multi-way CoGroupByKey join',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('tpcds_sf300',),
        worker_pool=_fixed('n4-highmem-8', 24),
        topology_params={'output_format': 'parquet'},
        rationale='Fixed-pool Java shallow 3-way CoGroupByKey high-fan-in join baseline.',
    ),
    BenchmarkSpec(
        id='B8-I2',
        topology='B8',
        topology_name='B8 - Shallow multi-way CoGroupByKey join',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('tpcds_sf300',),
        worker_pool=_fixed('n4-highmem-8', 24),
        topology_params={'output_format': 'parquet'},
        rationale='Single-variable Python vs. Java StateBackedIterable join A/B against B8-I1.',
    ),
    BenchmarkSpec(
        id='B8-I3',
        topology='B8',
        topology_name='B8 - Shallow multi-way CoGroupByKey join',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.ICEBERG_WRITE,),
        datasets=('tpcds_sf300',),
        worker_pool=_fixed('n4-highmem-8', 24),
        rationale='Single-variable post-join partitioned Iceberg write vs. GCS WriteFiles A/B vs B8-I1.',
    ),

    # B9 - Bulk KV scan, join, and throttled mutation backfill (2 rows)
    BenchmarkSpec(
        id='B9-I1',
        topology='B9',
        topology_name='B9 - Bulk KV scan, join, and throttled mutation backfill',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.BIGTABLE_SCAN, ConnectorKind.GCS_AVRO),
        sinks=(ConnectorKind.BIGTABLE_WRITE, ConnectorKind.PUBSUB_BATCH_PUBLISH, ConnectorKind.DLQ_SINK),
        datasets=('bigtable_entities_and_avro_signals',),
        worker_pool=_fixed('n4-highmem-8', 16),
        rationale='Intrinsic Java Bigtable scan/join/write (2 MB mean mutations) + Pub/Sub audit + DLQ.',
    ),
    BenchmarkSpec(
        id='B9-I2',
        topology='B9',
        topology_name='B9 - Bulk KV scan, join, and throttled mutation backfill',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.BIGTABLE_SCAN, ConnectorKind.GCS_AVRO),
        sinks=(ConnectorKind.BIGTABLE_WRITE, ConnectorKind.PUBSUB_BATCH_PUBLISH, ConnectorKind.DLQ_SINK),
        datasets=('bigtable_entities_and_avro_signals',),
        worker_pool=_auto('n4-highmem-8', 8, 32, 16),
        rationale='Single-variable autoscaling stability under Bigtable client flow-control backpressure.',
    ),

    # B10 - Multi-source Flatten, multi-stage aggregation, and multi-sink fan-out with DLQ (2 rows)
    BenchmarkSpec(
        id='B10-I1',
        topology='B10',
        topology_name='B10 - Multi-source Flatten, multi-stage aggregation, and multi-sink fan-out with DLQ',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.BQ_STORAGE_READ,),
        sinks=(ConnectorKind.BQ_FILE_LOADS, ConnectorKind.GCS_WRITE_FILES, ConnectorKind.DLQ_SINK),
        datasets=('tpcds_sf300',),
        worker_pool=_auto('n4-standard-8', 8, 48, 16),
        topology_params={'bq_sink_count': 2, 'dlq_format': 'jsonl'},
        rationale='Java global-windowed 3-table BQ Flatten, multi-stage agg, 2x BQ File Loads + GCS DLQ.',
    ),
    BenchmarkSpec(
        id='B10-I2',
        topology='B10',
        topology_name='B10 - Multi-source Flatten, multi-stage aggregation, and multi-sink fan-out with DLQ',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.BQ_STORAGE_READ,),
        sinks=(ConnectorKind.BQ_FILE_LOADS, ConnectorKind.GCS_WRITE_FILES, ConnectorKind.DLQ_SINK),
        datasets=('tpcds_sf300',),
        worker_pool=_auto('n4-standard-8', 8, 48, 16),
        topology_params={'bq_sink_count': 2, 'dlq_format': 'jsonl'},
        rationale='Single-variable Python vs. Java multi-table BQ Flatten/fan-out A/B against B10-I1.',
    ),

    # B11 - Hybrid Sort-Merge Bucket (SMB) join and downstream shuffle (2 rows)
    BenchmarkSpec(
        id='B11-I1',
        topology='B11',
        topology_name='B11 - Hybrid Sort-Merge Bucket (SMB) join and downstream shuffle',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.SORTED_BUCKET_IO,),
        sinks=(ConnectorKind.GCS_WRITE_FILES, ConnectorKind.BQ_FILE_LOADS),
        datasets=('presorted_smb_256',),
        worker_pool=_fixed('n4-highmem-8', 32),
        scheduling_mode=SchedulingMode.ON_DEMAND,
        topology_params={'num_buckets': 256, 'output_format': 'avro'},
        rationale='Bucket-aligned (256 vCPU) Java hybrid SMB 0-shuffle join + 200 MB side input + Combine.',
    ),
    BenchmarkSpec(
        id='B11-I2',
        topology='B11',
        topology_name='B11 - Hybrid Sort-Merge Bucket (SMB) join and downstream shuffle',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.SORTED_BUCKET_IO,),
        sinks=(ConnectorKind.GCS_WRITE_FILES, ConnectorKind.BQ_FILE_LOADS),
        datasets=('presorted_smb_256',),
        worker_pool=_fixed('n4-highmem-8', 32),
        scheduling_mode=SchedulingMode.FLEXRS,
        topology_params={'num_buckets': 256, 'output_format': 'avro'},
        rationale='Single-variable FlexRS Spot preemption recovery on hybrid SMB against B11-I1.',
    ),

    # B12 - Two-phase global analysis and dual-split transform (TFX/TFT) (2 rows)
    BenchmarkSpec(
        id='B12-I1',
        topology='B12',
        topology_name='B12 - Two-phase global analysis and dual-split transform (TFX/TFT)',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.GCS_TFRECORD,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('kaggle_criteo_scaled',),
        worker_pool=_fixed('n4-highmem-16', 20),
        topology_params={'train_split': 0.8, 'top_k_vocab': 100_000, 'output_format': 'tfrecord'},
        rationale='Canonical Python TFX/TFT 50+ combiner analysis and 80/20 Train/Eval TFRecord writes.',
    ),
    BenchmarkSpec(
        id='B12-I2',
        topology='B12',
        topology_name='B12 - Two-phase global analysis and dual-split transform (TFX/TFT)',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.GCS_TFRECORD,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('kaggle_criteo_scaled',),
        worker_pool=_fixed('m1-ultramem-40', 8),
        topology_params={'train_split': 0.8, 'top_k_vocab': 100_000, 'output_format': 'tfrecord'},
        rationale='Single-variable UltraMem (961 GB RAM/VM, 320 vCPU) vs. HighMem A/B against B12-I1.',
    ),

    # B13 - Bloom-filter pre-filtered join and extreme fan-in reduction (2 rows)
    BenchmarkSpec(
        id='B13-I1',
        topology='B13',
        topology_name='B13 - Bloom-filter pre-filtered join and extreme fan-in reduction',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('bloom_join_parquet',),
        worker_pool=_fixed('n4-standard-8', 32),
        shuffle_mode=ShuffleMode.SERVICE,
        topology_params={'bloom_fpr': 0.01, 'heavy_keys': 100, 'output_format': 'parquet'},
        rationale='Shuffle Service baseline for 1% FPR Bloom filter + 100M-to-100 extreme fan-in.',
    ),
    BenchmarkSpec(
        id='B13-I2',
        topology='B13',
        topology_name='B13 - Bloom-filter pre-filtered join and extreme fan-in reduction',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('bloom_join_parquet',),
        worker_pool=_fixed(
            'n4-standard-8', 32, disk_type='hyperdisk-balanced', disk_size_gb=500),
        shuffle_mode=ShuffleMode.WORKER_DISK,
        topology_params={'bloom_fpr': 0.01, 'heavy_keys': 100, 'output_format': 'parquet'},
        rationale='Single-variable Worker-disk shuffle (500 GB Hyperdisk) vs. Shuffle Service A/B.',
    ),

    # B14 - GPU batched RunInference (3 rows)
    BenchmarkSpec(
        id='B14-I1',
        topology='B14',
        topology_name='B14 - GPU batched RunInference',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.GCS_TEXT_CSV_JSON, ConnectorKind.CUSTOM_DOFN_READ),
        sinks=(ConnectorKind.CUSTOM_DOFN_SINK, ConnectorKind.GCS_WRITE_FILES, ConnectorKind.DLQ_SINK),
        datasets=('imagenet_1m_jpegs',),
        worker_pool=_fixed('n1-standard-4', 16, gpu_type='nvidia-tesla-t4', gpu_count=1),
        topology_params={
            'model': 'resnet101',
            'precision': 'fp16',
            'batch_size': 32,
            'model_uri': 'gs://apache-beam-ml/models/imagenet_classification_resnet101.pt',
        },
        rationale='Vision ResNet-101 FP16 on T4 GPU with custom artifact sink + GCS DLQ.',
    ),
    BenchmarkSpec(
        id='B14-I2',
        topology='B14',
        topology_name='B14 - GPU batched RunInference',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.BQ_EXPORT_READ,),
        sinks=(ConnectorKind.BQ_FILE_LOADS, ConnectorKind.GCS_WRITE_FILES, ConnectorKind.DLQ_SINK),
        datasets=('sentences_2m_nlp',),
        worker_pool=_fixed('g2-standard-8', 8, gpu_type='nvidia-l4', gpu_count=1),
        topology_params={
            'model': 'BAAI/bge-large-en-v1.5',
            'precision': 'fp16',
            'batch_size': 64,
            'length_bucketed': True,
        },
        rationale='NLP BGE-large-en-v1.5 FP16 length-bucketed inference on L4 GPU + BQ EXPORT/FILE_LOADS.',
    ),
    BenchmarkSpec(
        id='B14-I3',
        topology='B14',
        topology_name='B14 - GPU batched RunInference',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.PYTHON_XLANG_JAVA,
        sources=(ConnectorKind.BQ_STORAGE_READ,),
        sinks=(ConnectorKind.BQ_STORAGE_WRITE_BATCH, ConnectorKind.GCS_WRITE_FILES, ConnectorKind.DLQ_SINK),
        datasets=('sentences_2m_nlp',),
        worker_pool=_fixed('a2-highgpu-1g', 8, gpu_type='nvidia-tesla-a100', gpu_count=1),
        topology_params={
            'model': 'meta-llama/Llama-3.1-8B-Instruct',
            'engine': 'vllm',
            'precision': 'bf16',
            'max_new_tokens': 64,
            'batch_size': 32,
            'row_slice': 100_000,
        },
        rationale='vLLM Llama-3.1-8B-Instruct BF16 (100k slice) on A100 GPU with BQ Storage Read/Write.',
    ),

    # B15 - Iterative fixed-point graph loop (1 row)
    BenchmarkSpec(
        id='B15-I1',
        topology='B15',
        topology_name='B15 - Iterative fixed-point graph loop',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('rmat_graph_edges',),
        worker_pool=_fixed('n4-highmem-8', 32),
        topology_params={'rounds': 12, 'output_format': 'parquet'},
        rationale='12-round narrow serial shuffle convergence on fixed HighMem workers.',
    ),

    # B16 - Shallow side-input hash-join enrichment (1 row)
    BenchmarkSpec(
        id='B16-I1',
        topology='B16',
        topology_name='B16 - Shallow side-input hash-join enrichment',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('tpcds_sf300',),
        worker_pool=_fixed('n4-standard-8', 16),
        topology_params={'fact_table': 'store_sales', 'dim_table': 'customer', 'output_format': 'parquet'},
        rationale='Isolates 500 MB View.asMap broadcast materialization and worker cache hit rate at 0 shuffles.',
    ),

    # B17 - Batched external RPC enrichment (1 row)
    BenchmarkSpec(
        id='B17-I1',
        topology='B17',
        topology_name='B17 - Batched external RPC enrichment',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_AVRO,),
        sinks=(ConnectorKind.GCS_WRITE_FILES, ConnectorKind.DLQ_SINK),
        datasets=('synthetic_uniform_kv',),
        worker_pool=_fixed('n4-standard-4', 16),
        topology_params={
            'batch_size': 50,
            'rpc_latency_ms': 10,
            'config_size_mb': 1,
            'output_format': 'avro',
        },
        rationale='Isolates GroupIntoBatches(50) + 10 ms mock gRPC I/O-wait concurrency and 3-way fan-out.',
    ),

    # B18 - CPU-only batched ML inference and offline evaluation (2 rows)
    BenchmarkSpec(
        id='B18-I1',
        topology='B18',
        topology_name='B18 - CPU-only batched ML inference and offline evaluation',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('kaggle_criteo_scaled',),
        worker_pool=_fixed('n4-highmem-8', 32),
        topology_params={'model': 'onnx_dlrm_3layer_mlp', 'batch_size': 256, 'output_format': 'parquet'},
        rationale='HighMem x86 CPU batched ONNX Runtime DLRM inference + grouped offline AUC eval.',
    ),
    BenchmarkSpec(
        id='B18-I2',
        topology='B18',
        topology_name='B18 - CPU-only batched ML inference and offline evaluation',
        suite=SuiteKind.BATCH,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.GCS_PARQUET,),
        sinks=(ConnectorKind.GCS_WRITE_FILES,),
        datasets=('kaggle_criteo_scaled',),
        worker_pool=_fixed('c4a-highmem-8', 32, is_arm64=True),
        topology_params={'model': 'onnx_dlrm_3layer_mlp', 'batch_size': 256, 'output_format': 'parquet'},
        rationale='Single-variable ARM64 vs. x86 CPU ML inference throughput and cost A/B against B18-I1.',
    ),
)


# ---------------------------------------------------------------------------
# All 55 Streaming Instantiated Benchmarks (S1-I1 .. S22-I2)
# ---------------------------------------------------------------------------

STREAMING_BENCHMARKS: Tuple[BenchmarkSpec, ...] = (
    # S1 - Stateless pass-through ingestion (14 rows)
    BenchmarkSpec(
        id='S1-I1',
        topology='S1',
        topology_name='S1 - Stateless pass-through ingestion',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 15),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'bq_swa_streams': 128, 'bq_trigger_sec': 5},
        rationale='Canonical exact-once Pub/Sub-to-BigQuery baseline (128 EO streams, 5s triggering).',
    ),
    BenchmarkSpec(
        id='S1-I2',
        topology='S1',
        topology_name='S1 - Stateless pass-through ingestion',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_ALO,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 15),
        delivery_mode=DeliveryMode.AT_LEAST_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        rationale='Single-variable ALO vs. EO A/B against S1-I1 isolating Streaming Engine deduplication cost.',
    ),
    BenchmarkSpec(
        id='S1-I3',
        topology='S1',
        topology_name='S1 - Stateless pass-through ingestion',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_ALO,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 15),
        delivery_mode=DeliveryMode.AT_LEAST_ONCE,
        streaming_intent=StreamingIntent.LOW_COST,
        rationale='Single-variable Low-cost vs. Classic intent A/B against S1-I2 on stateless ALO.',
    ),
    BenchmarkSpec(
        id='S1-I4',
        topology='S1',
        topology_name='S1 - Stateless pass-through ingestion',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 15),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.LOW_LATENCY,
        topology_params={'bq_swa_streams': 128, 'bq_trigger_sec': 5},
        rationale='Single-variable Low-latency vs. Classic intent A/B against S1-I1 on stateless EO.',
    ),
    BenchmarkSpec(
        id='S1-I5',
        topology='S1',
        topology_name='S1 - Stateless pass-through ingestion',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('c4a-standard-4', 15, is_arm64=True),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'bq_swa_streams': 128, 'bq_trigger_sec': 5},
        rationale='Single-variable ARM64 vs. x86 streaming worker efficiency A/B against S1-I1.',
    ),
    BenchmarkSpec(
        id='S1-I6',
        topology='S1',
        topology_name='S1 - Stateless pass-through ingestion',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('low_rate_1mbps',),
        worker_pool=WorkerPoolSpec(auto_vm=AutoVmSpec(), fixed_workers=1),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'bq_swa_streams': 4, 'bq_trigger_sec': 5},
        rationale='Explicit <1 VM FYI exception (4 EO streams/5s) surfacing default AutoVM + Streaming Engine floor.',
    ),
    BenchmarkSpec(
        id='S1-I7',
        topology='S1',
        topology_name='S1 - Stateless pass-through ingestion',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.PUBSUB_WRITE,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 15),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        rationale='Pure native-Python PubsubIO read/write FnAPI exact-once baseline (zero xlang overhead).',
    ),
    BenchmarkSpec(
        id='S1-I8',
        topology='S1',
        topology_name='S1 - Stateless pass-through ingestion',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BIGTABLE_WRITE,),
        datasets=('cold_key_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 15),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'bt_nodes': 15},
        rationale='Stateless Bigtable sink baseline using 50M uniform keys on a 15-node SSD cluster.',
    ),
    BenchmarkSpec(
        id='S1-I9',
        topology='S1',
        topology_name='S1 - Stateless pass-through ingestion',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.SPANNER_WRITE,),
        datasets=('cold_key_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 15),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'spanner_nodes': 30},
        rationale='Spanner streaming write baseline using 50M UUID keys on a 30-node Spanner instance.',
    ),
    BenchmarkSpec(
        id='S1-I10',
        topology='S1',
        topology_name='S1 - Stateless pass-through ingestion',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_STREAMING_FILE_LOADS,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 15),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'bq_file_loads_trigger_sec': 300},
        rationale='Single-variable Streaming BQ File Loads (5m trigger) vs. SWA A/B against S1-I1.',
    ),
    BenchmarkSpec(
        id='S1-I11',
        topology='S1',
        topology_name='S1 - Stateless pass-through ingestion',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.KAFKA_READ_BALANCED,),
        sinks=(ConnectorKind.ICEBERG_WRITE,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 18),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'kafka_partitions': 64, 'iceberg_trigger_sec': 60},
        rationale='Strategic Java Managed Iceberg streaming lakehouse sink (60s triggering, 0-drain-loss).',
    ),
    BenchmarkSpec(
        id='S1-I12',
        topology='S1',
        topology_name='S1 - Stateless pass-through ingestion',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.PYTHON_XLANG_JAVA,
        sources=(ConnectorKind.KAFKA_READ_BALANCED,),
        sinks=(ConnectorKind.ICEBERG_WRITE,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 18),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'kafka_partitions': 64, 'iceberg_trigger_sec': 60},
        rationale='Single-variable Python xlang Managed Iceberg RSS, commit lag, and drain A/B vs S1-I11.',
    ),
    BenchmarkSpec(
        id='S1-I13',
        topology='S1',
        topology_name='S1 - Stateless pass-through ingestion',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.GCS_FILE_WATCH,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('gcs_microbatch_file_stream',),
        worker_pool=_fixed('n4-standard-4', 15),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'bq_swa_streams': 128, 'bq_trigger_sec': 5, 'poll_interval_sec': 5},
        rationale='Isolated fixed-pool GCS file-watch (FileIO.matchContinuously) source benchmark.',
    ),
    BenchmarkSpec(
        id='S1-I14',
        topology='S1',
        topology_name='S1 - Stateless pass-through ingestion',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.SPANNER_CDC_READ,),
        sinks=(ConnectorKind.BQ_SWA_ALO,),
        datasets=('spanner_cdc_mutation_stream',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.AT_LEAST_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'spanner_nodes': 30},
        rationale='Spanner Change Streams CDC source to BigQuery SWA ALO (required for row mutations).',
    ),

    # S2 - Single-hop raw grouping (GroupByKey) (2 rows)
    BenchmarkSpec(
        id='S2-I1',
        topology='S2',
        topology_name='S2 - Single-hop raw grouping (GroupByKey)',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.PUBSUB_WRITE,),
        datasets=('cold_key_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'window_sec': 60},
        rationale='High-cardinality 50M-key single-hop EO shuffle baseline (1m FixedWindows).',
    ),
    BenchmarkSpec(
        id='S2-I2',
        topology='S2',
        topology_name='S2 - Single-hop raw grouping (GroupByKey)',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.PUBSUB_WRITE,),
        datasets=('cold_key_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'window_sec': 60},
        rationale='Single-variable Python FnAPI streaming GBK coder/shuffle overhead A/B vs S2-I1.',
    ),

    # S3 - FixedWindow ValueState RMW (5 rows)
    BenchmarkSpec(
        id='S3-I1',
        topology='S3',
        topology_name='S3 - FixedWindow ValueState RMW',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'window_sec': 120, 'bq_swa_streams': 128, 'bq_trigger_sec': 5},
        rationale='Hot RAM-resident ValueState RMW and steady 2m FixedWindow watermark timer baseline.',
    ),
    BenchmarkSpec(
        id='S3-I2',
        topology='S3',
        topology_name='S3 - FixedWindow ValueState RMW',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('cold_key_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'window_sec': 120, 'bq_swa_streams': 128, 'bq_trigger_sec': 5},
        rationale='Single-variable 50M cold-key Bigtable GetData cache-miss stress vs. S3-I1.',
    ),
    BenchmarkSpec(
        id='S3-I3',
        topology='S3',
        topology_name='S3 - FixedWindow ValueState RMW',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('cold_key_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.LOW_COST,
        topology_params={'window_sec': 120, 'bq_swa_streams': 128, 'bq_trigger_sec': 5},
        rationale='Single-variable Low-cost intent A/B against S3-I2 on Bigtable GetData-heavy cold state.',
    ),
    BenchmarkSpec(
        id='S3-I4',
        topology='S3',
        topology_name='S3 - FixedWindow ValueState RMW',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('spiky_1kb_70_220mbps',),
        worker_pool=_auto('n4-standard-4', 6, 28, 10),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'window_sec': 120, 'bq_swa_streams': 128, 'bq_trigger_sec': 5},
        rationale='Acute 3x step-burst autoscaling scale-up latency and backlog drain on pinned n4-standard-4.',
    ),
    BenchmarkSpec(
        id='S3-I5',
        topology='S3',
        topology_name='S3 - FixedWindow ValueState RMW',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('spiky_1kb_70_220mbps',),
        worker_pool=WorkerPoolSpec(
            auto_vm=AutoVmSpec(
                families=('n4', 'n4d', 'c4', 'c4d'),
                cpu_count=4,
                min_ram_gb=15,
                streaming_rightfitting=True,
            ),
            min_workers=6,
            max_workers=28,
            initial_workers=10,
        ),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'window_sec': 120, 'bq_swa_streams': 128, 'bq_trigger_sec': 5},
        rationale='Single-variable Streaming AutoVM vs. pinned n4-standard-4 A/B against S3-I4.',
    ),

    # S4 - FixedWindow MapState subkey access (1 row)
    BenchmarkSpec(
        id='S4-I1',
        topology='S4',
        topology_name='S4 - FixedWindow MapState subkey access',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('hotkey_skewed_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'window_sec': 120, 'subkeys_per_key': 100, 'bq_swa_streams': 128, 'bq_trigger_sec': 5},
        rationale='MapState 100-subkey lookups and hot-key range serialization contention baseline (2m FixedWindows).',
    ),

    # S5 - SessionWindows combining (Combine.perKey) (1 row)
    BenchmarkSpec(
        id='S5-I1',
        topology='S5',
        topology_name='S5 - SessionWindows combining (Combine.perKey)',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'session_gap_sec': 30, 'bq_swa_streams': 128, 'bq_trigger_sec': 5},
        rationale='Short 30s-gap merging SessionWindows Combine metadata merge and timer churn baseline.',
    ),

    # S6 - SlidingWindows BagState accumulation (2 rows)
    BenchmarkSpec(
        id='S6-I1',
        topology='S6',
        topology_name='S6 - SlidingWindows BagState accumulation',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'window_sec': 120, 'slide_sec': 10, 'bq_swa_streams': 128, 'bq_trigger_sec': 5},
        rationale='120s/10s SlidingWindows (12x pane write amplification) BagState baseline.',
    ),
    BenchmarkSpec(
        id='S6-I2',
        topology='S6',
        topology_name='S6 - SlidingWindows BagState accumulation',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.LOW_COST,
        topology_params={'window_sec': 120, 'slide_sec': 10, 'bq_swa_streams': 128, 'bq_trigger_sec': 5},
        rationale='Single-variable Low-cost intent state-write coalescing under 12x write amplification vs S6-I1.',
    ),

    # S7 - 5-hop serial shuffle chain (2 rows)
    BenchmarkSpec(
        id='S7-I1',
        topology='S7',
        topology_name='S7 - 5-hop serial shuffle chain',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.PUBSUB_WRITE,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'window_sec': 60, 'shuffle_hops': 5, 'num_keys': 4096},
        rationale='5-hop serial shuffle amplification and cumulative latency baseline (1m FixedWindows).',
    ),
    BenchmarkSpec(
        id='S7-I2',
        topology='S7',
        topology_name='S7 - 5-hop serial shuffle chain',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.PUBSUB_WRITE,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.LOW_LATENCY,
        topology_params={'window_sec': 60, 'shuffle_hops': 5, 'num_keys': 4096},
        rationale='Single-variable Low-latency SLA gate across 5 chained shuffle boundaries vs. S7-I1.',
    ),

    # S8 - Periodic side input and FixedWindow Combine with DLQ (3 rows)
    BenchmarkSpec(
        id='S8-I1',
        topology='S8',
        topology_name='S8 - Periodic side input and FixedWindow Combine with DLQ',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.KAFKA_READ_BALANCED, ConnectorKind.BQ_PERIODIC_SIDE_INPUT),
        sinks=(ConnectorKind.BQ_SWA_ALO, ConnectorKind.PUBSUB_WRITE, ConnectorKind.DLQ_SINK),
        datasets=('uniform_1kb_110mbps', 'periodic_reference_lookup'),
        worker_pool=_fixed('n4-standard-4', 18),
        delivery_mode=DeliveryMode.AT_LEAST_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'kafka_partitions': 64, 'window_sec': 60, 'side_input_refresh_sec': 180, 'dlq_rate': 0.01},
        rationale='Dominant #1 SECU cohort: 64p Kafka, 3m BQ side input, 1m Combine, 1% DLQ -> BQ ALO.',
    ),
    BenchmarkSpec(
        id='S8-I2',
        topology='S8',
        topology_name='S8 - Periodic side input and FixedWindow Combine with DLQ',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.KAFKA_READ_BALANCED, ConnectorKind.BQ_PERIODIC_SIDE_INPUT),
        sinks=(ConnectorKind.BQ_SWA_ALO, ConnectorKind.PUBSUB_WRITE, ConnectorKind.DLQ_SINK),
        datasets=('uniform_1kb_110mbps', 'periodic_reference_lookup'),
        worker_pool=_fixed('n4-standard-4', 18),
        delivery_mode=DeliveryMode.AT_LEAST_ONCE,
        streaming_intent=StreamingIntent.LOW_COST,
        topology_params={'kafka_partitions': 64, 'window_sec': 60, 'side_input_refresh_sec': 180, 'dlq_rate': 0.01},
        rationale='Single-variable Low-cost SECU savings gate on #1 fleet cohort vs. S8-I1.',
    ),
    BenchmarkSpec(
        id='S8-I3',
        topology='S8',
        topology_name='S8 - Periodic side input and FixedWindow Combine with DLQ',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.PYTHON_XLANG_JAVA,
        sources=(ConnectorKind.KAFKA_READ_BALANCED, ConnectorKind.BQ_PERIODIC_SIDE_INPUT),
        sinks=(ConnectorKind.BQ_SWA_ALO, ConnectorKind.PUBSUB_WRITE, ConnectorKind.DLQ_SINK),
        datasets=('uniform_1kb_110mbps', 'periodic_reference_lookup'),
        worker_pool=_fixed('n4-standard-4', 18),
        delivery_mode=DeliveryMode.AT_LEAST_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'kafka_partitions': 64, 'window_sec': 60, 'side_input_refresh_sec': 180, 'dlq_rate': 0.01},
        rationale='Single-variable Python xlang KafkaIO + broadcast side-input dual-container A/B vs S8-I1.',
    ),

    # S9 - Hot/cold split Combine with multi-sink fan-out (2 rows)
    BenchmarkSpec(
        id='S9-I1',
        topology='S9',
        topology_name='S9 - Hot/cold split Combine with multi-sink fan-out',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ, ConnectorKind.BQ_PERIODIC_SIDE_INPUT),
        sinks=(ConnectorKind.BQ_SWA_ALO,),
        datasets=('hotkey_skewed_1kb_110mbps', 'periodic_reference_lookup'),
        worker_pool=_fixed('n4-standard-4', 18),
        delivery_mode=DeliveryMode.AT_LEAST_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={
            'window_sec': 60,
            'side_input_refresh_sec': 180,
            'hot_salt_factor': 16,
            'bq_sink_tables': 4,
        },
        rationale='#2 SECU cohort: 16x salted hot Combine + cold multi-family state to 4x BQ ALO.',
    ),
    BenchmarkSpec(
        id='S9-I2',
        topology='S9',
        topology_name='S9 - Hot/cold split Combine with multi-sink fan-out',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ, ConnectorKind.BQ_PERIODIC_SIDE_INPUT),
        sinks=(ConnectorKind.BQ_SWA_ALO,),
        datasets=('hotkey_skewed_1kb_110mbps', 'periodic_reference_lookup'),
        worker_pool=_fixed('n4-standard-4', 18),
        delivery_mode=DeliveryMode.AT_LEAST_ONCE,
        streaming_intent=StreamingIntent.LOW_COST,
        topology_params={
            'window_sec': 60,
            'side_input_refresh_sec': 180,
            'hot_salt_factor': 16,
            'bq_sink_tables': 4,
        },
        rationale='Single-variable Low-cost SECU savings gate on #2 fleet cohort vs. S9-I1.',
    ),

    # S10 - Early, on-time, and late triggered Combine (2 rows)
    BenchmarkSpec(
        id='S10-I1',
        topology='S10',
        topology_name='S10 - Early, on-time, and late triggered Combine',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('late_event_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 18),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={
            'window_sec': 300,
            'early_trigger_sec': 15,
            'allowed_lateness_sec': 360,
            'bq_swa_streams': 128,
            'bq_trigger_sec': 5,
        },
        rationale='High LSM timer-scan rate (5m FixedWindows, 15s early, 6m allowed lateness).',
    ),
    BenchmarkSpec(
        id='S10-I2',
        topology='S10',
        topology_name='S10 - Early, on-time, and late triggered Combine',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('late_event_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 18),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.LOW_COST,
        topology_params={
            'window_sec': 300,
            'early_trigger_sec': 15,
            'allowed_lateness_sec': 360,
            'bq_swa_streams': 128,
            'bq_trigger_sec': 5,
        },
        rationale='Single-variable Low-cost LSM timer/state compaction A/B against S10-I1.',
    ),

    # S11 - Unbounded SDF source to Redistribute reshuffle (3 rows)
    BenchmarkSpec(
        id='S11-I1',
        topology='S11',
        topology_name='S11 - Unbounded SDF source to Redistribute reshuffle',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.KAFKA_READ_BALANCED,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 18),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'kafka_partitions': 64, 'redistribute_buckets': 4096, 'bq_swa_streams': 128, 'bq_trigger_sec': 5},
        rationale='Canonical balanced 64p Kafka ETL EO ingestion baseline.',
    ),
    BenchmarkSpec(
        id='S11-I2',
        topology='S11',
        topology_name='S11 - Unbounded SDF source to Redistribute reshuffle',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.KAFKA_READ_OVERPARTITIONED,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 18),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'kafka_partitions': 1024, 'redistribute_buckets': 4096, 'bq_swa_streams': 128, 'bq_trigger_sec': 5},
        rationale='Single-variable 1,024p vs. 64p unbounded SDF GlobalWindow offset-state checkpoint A/B.',
    ),
    BenchmarkSpec(
        id='S11-I3',
        topology='S11',
        topology_name='S11 - Unbounded SDF source to Redistribute reshuffle',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.KAFKA_READ_BALANCED,),
        sinks=(ConnectorKind.KAFKA_WRITE_EOS,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 18),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'kafka_partitions': 64, 'redistribute_buckets': 4096, 'eos_shards': 64, 'eos_group': 'eos-sink'},
        rationale='Single-variable Kafka-to-Kafka EOS transactional sink (withEOS) vs. BQ SWA A/B.',
    ),

    # S12 - Parallel stateful entity aggregators (2 rows)
    BenchmarkSpec(
        id='S12-I1',
        topology='S12',
        topology_name='S12 - Parallel stateful entity aggregators',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.PUBSUB_WRITE,),
        datasets=('large_payload_16kb_112mbps',),
        worker_pool=_fixed('n4-highmem-4', 18),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'entity_branches': 6, 'flush_timer_sec': 60},
        rationale='Triggers Streaming Engine state commit and inbox spill across 6 parallel ValueState branches on 16 KB payloads.',
    ),
    BenchmarkSpec(
        id='S12-I2',
        topology='S12',
        topology_name='S12 - Parallel stateful entity aggregators',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BIGTABLE_WRITE,),
        datasets=('large_payload_16kb_112mbps',),
        worker_pool=_fixed('n4-highmem-4', 18),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'entity_branches': 6, 'flush_timer_sec': 60, 'bt_nodes': 15},
        rationale='Single-variable stateful entity-store Bigtable sink testing 60s flush-burst backpressure.',
    ),

    # S13 - SlidingWindows aggregation with heterogeneous multi-sink fan-out (1 row)
    BenchmarkSpec(
        id='S13-I1',
        topology='S13',
        topology_name='S13 - SlidingWindows aggregation with heterogeneous multi-sink fan-out',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.PUBSUB_WRITE, ConnectorKind.BQ_STREAMING_INSERTS, ConnectorKind.BQ_SWA_EO),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={
            'window_sec': 300,
            'slide_sec': 60,
            'rollup_window_sec': 300,
            'alert_rate': 0.05,
            'bq_swa_streams': 128,
            'bq_trigger_sec': 5,
        },
        rationale='3-way heterogeneous sink fan-out (5% Pub/Sub alerts, BQ insertAll, 5m rollup BQ SWA EO).',
    ),

    # S14 - Stateful GroupIntoBatches with external RPC and DLQ (2 rows)
    BenchmarkSpec(
        id='S14-I1',
        topology='S14',
        topology_name='S14 - Stateful GroupIntoBatches with external RPC and DLQ',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO, ConnectorKind.PUBSUB_WRITE, ConnectorKind.DLQ_SINK),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={
            'batch_size': 50,
            'max_buffer_ms': 500,
            'rpc_latency_ms': 15,
            'dlq_rate': 0.02,
            'bq_swa_streams': 128,
            'bq_trigger_sec': 5,
        },
        rationale='GroupIntoBatches(50, 500ms) + 15 ms blocking mock RPC + 2% DLQ fixed-pool baseline.',
    ),
    BenchmarkSpec(
        id='S14-I2',
        topology='S14',
        topology_name='S14 - Stateful GroupIntoBatches with external RPC and DLQ',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO, ConnectorKind.PUBSUB_WRITE, ConnectorKind.DLQ_SINK),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_auto('n4-standard-4', 8, 32, 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={
            'batch_size': 50,
            'max_buffer_ms': 500,
            'rpc_latency_ms': 15,
            'dlq_rate': 0.02,
            'bq_swa_streams': 128,
            'bq_trigger_sec': 5,
        },
        rationale='Single-variable autoscaling stability under blocking 15 ms RPC wait / low worker CPU.',
    ),

    # S15 - Skewed dynamic-destination sink with AutoSharding (1 row)
    BenchmarkSpec(
        id='S15-I1',
        topology='S15',
        topology_name='S15 - Skewed dynamic-destination sink with AutoSharding',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('hotkey_skewed_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={
            'dest_weights': [50, 25, 15, 7, 3],
            'bq_auto_sharding': True,
            'bq_trigger_sec': 5,
        },
        rationale='Skewed 50/25/15/7/3% dynamic BQ destination routing through WithShardedKey AutoSharding.',
    ),

    # S16 - Windowed sharded file writes (WriteFiles) (1 row)
    BenchmarkSpec(
        id='S16-I1',
        topology='S16',
        topology_name='S16 - Windowed sharded file writes (WriteFiles)',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.KAFKA_READ_BALANCED,),
        sinks=(ConnectorKind.WINDOWED_GCS_WRITE_FILES,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'kafka_partitions': 64, 'window_sec': 60, 'num_shards': 32, 'output_format': 'parquet'},
        rationale='Kafka-to-GCS 1m windowed 32-shard Parquet WriteFiles boundary flush bursts & finalize.',
    ),

    # S17 - SessionWindows BagState accumulation (2 rows)
    BenchmarkSpec(
        id='S17-I1',
        topology='S17',
        topology_name='S17 - SessionWindows BagState accumulation',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.PUBSUB_WRITE,),
        datasets=('sinusoidal_4kb_60_180mbps',),
        worker_pool=WorkerPoolSpec(
            auto_vm=AutoVmSpec(
                families=('n4', 'n4d', 'c4', 'c4d'),
                cpu_count=4,
                min_ram_gb=15,
                streaming_rightfitting=True,
            ),
            min_workers=6,
            max_workers=28,
            initial_workers=12,
        ),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'session_gap_sec': 180},
        rationale='3m SessionWindows BagState read-merge-delete across live range splits under diurnal sine.',
    ),
    BenchmarkSpec(
        id='S17-I2',
        topology='S17',
        topology_name='S17 - SessionWindows BagState accumulation',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.PUBSUB_WRITE,),
        datasets=('sinusoidal_4kb_60_180mbps',),
        worker_pool=WorkerPoolSpec(
            auto_vm=AutoVmSpec(
                families=('n4', 'n4d', 'c4', 'c4d'),
                cpu_count=4,
                min_ram_gb=15,
                streaming_rightfitting=True,
            ),
            min_workers=6,
            max_workers=28,
            initial_workers=12,
        ),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.LOW_COST,
        topology_params={'session_gap_sec': 180},
        rationale='Single-variable Low-cost intent + diurnal autoscaling oscillation check vs S17-I1.',
    ),

    # S18 - Multi-way Redistribute DeMuxer fan-out (1 row)
    BenchmarkSpec(
        id='S18-I1',
        topology='S18',
        topology_name='S18 - Multi-way Redistribute DeMuxer fan-out',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.PUBSUB_WRITE, ConnectorKind.BQ_SWA_ALO),
        datasets=('high_qps_500b_108mbps',),
        worker_pool=_fixed('n4-standard-4', 18),
        delivery_mode=DeliveryMode.AT_LEAST_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'pubsub_branches': 6, 'bq_branches': 2, 'keys_per_branch': 1024},
        rationale='216k msg/s 8-way DeMuxer fan-out (6x Pub/Sub, 2x BQ ALO) stressing framing & commit coalescing.',
    ),

    # S19 - Stream-stream windowed CoGroupByKey join (1 row)
    BenchmarkSpec(
        id='S19-I1',
        topology='S19',
        topology_name='S19 - Stream-stream windowed CoGroupByKey join',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.KAFKA_READ_BALANCED,),
        sinks=(ConnectorKind.BQ_SWA_EO,),
        datasets=('uniform_1kb_110mbps',),
        worker_pool=_fixed('n4-highmem-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'kafka_partitions': 64, 'dual_topic': True, 'window_sec': 120, 'bq_swa_streams': 128, 'bq_trigger_sec': 5},
        rationale='Dual-topic Kafka (2 x 64p x 55k msg/s = 110 MB/s) 2m FixedWindow CoGroupByKey BagState join.',
    ),

    # S20 - Stateful TTL deduplication and compute-heavy ParDo with DLQ (2 rows)
    BenchmarkSpec(
        id='S20-I1',
        topology='S20',
        topology_name='S20 - Stateful TTL deduplication and compute-heavy ParDo with DLQ',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_ALO, ConnectorKind.PUBSUB_WRITE, ConnectorKind.DLQ_SINK),
        datasets=('cold_key_1kb_110mbps',),
        worker_pool=_fixed('n4-standard-4', 18),
        delivery_mode=DeliveryMode.AT_LEAST_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'ttl_sec': 60, 'sha256_rounds': 40, 'pubsub_use_id_attr': False},
        rationale='High-cardinality 60s TTL ValueState dedup + 40-round SHA-256 CPU burn + duplicate DLQ.',
    ),
    BenchmarkSpec(
        id='S20-I2',
        topology='S20',
        topology_name='S20 - Stateful TTL deduplication and compute-heavy ParDo with DLQ',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_ALO, ConnectorKind.PUBSUB_WRITE, ConnectorKind.DLQ_SINK),
        datasets=('cold_key_1kb_110mbps',),
        worker_pool=_fixed('c4a-standard-4', 18, is_arm64=True),
        delivery_mode=DeliveryMode.AT_LEAST_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={'ttl_sec': 60, 'sha256_rounds': 40, 'pubsub_use_id_attr': False},
        rationale='Single-variable ARM64 vs. x86 CPU-heavy SHA-256 + stateful dedup throughput and cost A/B.',
    ),

    # S21 - Deep 5-boundary mixed stateful DAG (3 rows)
    BenchmarkSpec(
        id='S21-I1',
        topology='S21',
        topology_name='S21 - Deep 5-boundary mixed stateful DAG',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ, ConnectorKind.BQ_PERIODIC_SIDE_INPUT),
        sinks=(ConnectorKind.BQ_SWA_EO, ConnectorKind.PUBSUB_WRITE, ConnectorKind.DLQ_SINK),
        datasets=('uniform_1kb_110mbps', 'periodic_reference_lookup'),
        worker_pool=_fixed('n4-highmem-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={
            'side_input_refresh_sec': 180,
            'map_subkeys': 100,
            'combine_window_sec': 60,
            'batch_size': 50,
            'max_buffer_ms': 500,
            'dlq_rate': 0.01,
            'bq_swa_streams': 128,
            'bq_trigger_sec': 5,
        },
        rationale='Deep 5-boundary mixed enterprise DAG baseline for compounded end-to-end SLA latency.',
    ),
    BenchmarkSpec(
        id='S21-I2',
        topology='S21',
        topology_name='S21 - Deep 5-boundary mixed stateful DAG',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ, ConnectorKind.BQ_PERIODIC_SIDE_INPUT),
        sinks=(ConnectorKind.BQ_SWA_EO, ConnectorKind.PUBSUB_WRITE, ConnectorKind.DLQ_SINK),
        datasets=('uniform_1kb_110mbps', 'periodic_reference_lookup'),
        worker_pool=_fixed('n4-highmem-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.LOW_LATENCY,
        topology_params={
            'side_input_refresh_sec': 180,
            'map_subkeys': 100,
            'combine_window_sec': 60,
            'batch_size': 50,
            'max_buffer_ms': 500,
            'dlq_rate': 0.01,
            'bq_swa_streams': 128,
            'bq_trigger_sec': 5,
        },
        rationale='Single-variable Low-latency SLA gate across 5 chained stateful/shuffle boundaries.',
    ),
    BenchmarkSpec(
        id='S21-I3',
        topology='S21',
        topology_name='S21 - Deep 5-boundary mixed stateful DAG',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.JAVA,
        sources=(ConnectorKind.PUBSUB_READ, ConnectorKind.BQ_PERIODIC_SIDE_INPUT),
        sinks=(ConnectorKind.BQ_SWA_EO, ConnectorKind.PUBSUB_WRITE, ConnectorKind.DLQ_SINK),
        datasets=('uniform_1kb_110mbps', 'periodic_reference_lookup'),
        worker_pool=_fixed('n4-highmem-4', 16),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.LOW_COST,
        topology_params={
            'side_input_refresh_sec': 180,
            'map_subkeys': 100,
            'combine_window_sec': 60,
            'batch_size': 50,
            'max_buffer_ms': 500,
            'dlq_rate': 0.01,
            'bq_swa_streams': 128,
            'bq_trigger_sec': 5,
        },
        rationale='Single-variable Low-cost SECU-vs-latency trade-off gate across 5 boundaries.',
    ),

    # S22 - Streaming ML RunInference (GPU and rightfitting) (2 rows)
    BenchmarkSpec(
        id='S22-I1',
        topology='S22',
        topology_name='S22 - Streaming ML RunInference (GPU and rightfitting)',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.PYTHON,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.PUBSUB_WRITE, ConnectorKind.DLQ_SINK),
        datasets=('replayed_sentences_50k',),
        worker_pool=_auto('n1-standard-4', 20, 64, 20, gpu_type='nvidia-tesla-t4', gpu_count=1),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={
            'model': 'distilbert-base-uncased-finetuned-sst-2-english',
            'model_uri': 'gs://apache-beam-ml/models/huggingface.sentiment.distilbert-base-uncased.pth',
            'precision': 'fp16',
            'engine': 'tensorrt',
            'batch_size': 64,
        },
        rationale='DistilBERT-base-uncased TensorRT FP16 (batch=64) T4 GPU streaming NLP inference + DLQ.',
    ),
    BenchmarkSpec(
        id='S22-I2',
        topology='S22',
        topology_name='S22 - Streaming ML RunInference (GPU and rightfitting)',
        suite=SuiteKind.STREAMING,
        sdk=SdkKind.PYTHON_XLANG_JAVA,
        sources=(ConnectorKind.PUBSUB_READ,),
        sinks=(ConnectorKind.BQ_SWA_EO, ConnectorKind.PUBSUB_WRITE, ConnectorKind.DLQ_SINK),
        datasets=('replayed_imagenet_50k_uris',),
        worker_pool=WorkerPoolSpec(
            auto_vm=AutoVmSpec(
                families=('n4', 'n4d', 'c4', 'c4d'),
                cpu_count=4,
                min_ram_gb=15,
                streaming_rightfitting=True,
                pool_hints=(('io', 4, 15), ('ml', 8, 30)),
            ),
            min_workers=20,
            max_workers=64,
            initial_workers=50,
        ),
        delivery_mode=DeliveryMode.EXACTLY_ONCE,
        streaming_intent=StreamingIntent.CLASSIC,
        topology_params={
            'model': 'efficientnet_b0',
            'model_uri': 'gs://apache-beam-ml/models/efficientnet_b0_state_dict.pth',
            'batch_size': 16,
            'window_sec': 60,
            'trigger_sec': 30,
        },
        rationale='EfficientNet-B0 PyTorch CPU out-of-band GCS fetch + multi-pool streaming rightfitting.',
    ),
)

ALL_BENCHMARKS: Tuple[BenchmarkSpec, ...] = BATCH_BENCHMARKS + STREAMING_BENCHMARKS
BENCHMARKS_BY_ID: Dict[str, BenchmarkSpec] = {b.id: b for b in ALL_BENCHMARKS}


def select_benchmarks(
    suite: str = 'all',
    patterns: Optional[Sequence[str]] = None,
    sdks: Optional[Sequence[str]] = None,
) -> List[BenchmarkSpec]:
  """Filters benchmarks by suite ('batch'|'streaming'|'all'), ID/topology globs, and SDK."""
  selected: List[BenchmarkSpec] = []
  for spec in ALL_BENCHMARKS:
    if suite != 'all' and spec.suite.value != suite:
      continue
    if sdks and spec.sdk.value not in sdks:
      continue
    if patterns:
      matched = any(
          fnmatch.fnmatch(spec.id.upper(), pat.upper())
          or fnmatch.fnmatch(spec.topology.upper(), pat.upper())
          for pat in patterns)
      if not matched:
        continue
    selected.append(spec)
  return selected
