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
"""Shared schemas, deterministic hashing, and IO helpers for Python benchmarks."""

import contextlib
import hashlib
import json
import typing
import uuid
from typing import Any
from typing import Dict
from typing import Optional

import apache_beam as beam
from apache_beam.io import filesystems
from apache_beam.io import parquetio
from apache_beam.io import textio
from apache_beam.io.gcp import bigquery
from apache_beam.options.pipeline_options import CrossLanguageOptions
from apache_beam.utils import subprocess_server


def enter_xlang_context(options) -> contextlib.ExitStack:
  """Enters Beam's beam_services and subprocess cache contexts for async p.run()."""
  stack = contextlib.ExitStack()
  stack.enter_context(
      subprocess_server.JavaJarServer.beam_services(
          options.view_as(CrossLanguageOptions).beam_services))
  stack.enter_context(subprocess_server.SubprocessServer.cache_subprocesses())
  return stack

BENCHMARK_BQ_SCHEMA = {
    'fields': [
        {'name': 'record_key', 'type': 'STRING', 'mode': 'NULLABLE'},
        {'name': 'event_ts_ms', 'type': 'INT64', 'mode': 'NULLABLE'},
        {'name': 'customer_id', 'type': 'INT64', 'mode': 'NULLABLE'},
        {'name': 'item_id', 'type': 'INT64', 'mode': 'NULLABLE'},
        {'name': 'metric_value', 'type': 'FLOAT64', 'mode': 'NULLABLE'},
        {'name': 'category', 'type': 'INT64', 'mode': 'NULLABLE'},
        {'name': 'payload', 'type': 'STRING', 'mode': 'NULLABLE'},
    ]
}


class BenchmarkRow(typing.NamedTuple):
  """Canonical Beam Schema NamedTuple matching Java BenchmarkRecord.BEAM_SCHEMA."""
  record_key: str
  event_ts_ms: int
  customer_id: int
  item_id: int
  metric_value: float
  category: int
  payload: str


beam.coders.registry.register_coder(BenchmarkRow, beam.coders.RowCoder)


def pyarrow_benchmark_schema():
  import pyarrow as pa
  return pa.schema([
      pa.field('record_key', pa.string()),
      pa.field('event_ts_ms', pa.int64()),
      pa.field('customer_id', pa.int64()),
      pa.field('item_id', pa.int64()),
      pa.field('metric_value', pa.float64()),
      pa.field('category', pa.int32()),
      pa.field('payload', pa.string()),
  ])


def stable_hash64(value: str) -> int:
  digest = hashlib.blake2b(value.encode('utf-8'), digest_size=8).digest()
  return int.from_bytes(digest, 'big', signed=False)


def normalize_dict(rec: Any) -> Dict[str, Any]:
  return {
      'record_key': str(rec.get('record_key', '')),
      'event_ts_ms': int(rec.get('event_ts_ms', 0) or 0),
      'customer_id': int(rec.get('customer_id', 0) or 0),
      'item_id': int(rec.get('item_id', 0) or 0),
      'metric_value': float(rec.get('metric_value', 0.0) or 0.0),
      'category': int(rec.get('category', 0) or 0),
      'payload': str(rec.get('payload', '')),
  }


def dict_to_row(rec: Any) -> BenchmarkRow:
  n = normalize_dict(rec)
  return BenchmarkRow(**n)


def parse_json_or_csv(line: str) -> Dict[str, Any]:
  stripped = line.strip()
  if not stripped:
    return normalize_dict({})
  if stripped.startswith('{'):
    try:
      return normalize_dict(json.loads(stripped))
    except Exception:
      return normalize_dict({'record_key': 'malformed', 'category': -1, 'payload': stripped})
  parts = stripped.split(',', 6)
  if len(parts) >= 7:
    return normalize_dict({
        'record_key': parts[0],
        'event_ts_ms': int(parts[1]),
        'customer_id': int(parts[2]),
        'item_id': int(parts[3]),
        'metric_value': float(parts[4]),
        'category': int(parts[5]),
        'payload': parts[6],
    })
  return normalize_dict({'record_key': parts[0], 'payload': stripped})


def make_payload(seed: int, target_bytes: int) -> str:
  if target_bytes <= 0:
    return ''
  chunk = hashlib.sha256(str(seed).encode('utf-8')).hexdigest()
  repeats = (target_bytes // len(chunk)) + 1
  return (chunk * repeats)[:target_bytes]


class MetricStatsCombineFn(beam.CombineFn):
  """Associative stats combiner (count, sum, min, max, max_ts, sample_item)."""
  def create_accumulator(self):
    return [0, 0.0, float('inf'), float('-inf'), 0, 0]

  def add_input(self, acc, elem):
    v = float(elem.get('metric_value', 0.0))
    acc[0] += 1
    acc[1] += v
    if v < acc[2]:
      acc[2] = v
    if v > acc[3]:
      acc[3] = v
    ts = int(elem.get('event_ts_ms', 0))
    if ts > acc[4]:
      acc[4] = ts
    acc[5] = int(elem.get('item_id', 0))
    return acc

  def merge_accumulators(self, accumulators):
    merged = self.create_accumulator()
    for a in accumulators:
      if a[0] == 0:
        continue
      merged[0] += a[0]
      merged[1] += a[1]
      merged[2] = min(merged[2], a[2])
      merged[3] = max(merged[3], a[3])
      merged[4] = max(merged[4], a[4])
      merged[5] = a[5]
    return merged

  def extract_output(self, acc):
    return {
        'count': acc[0],
        'sum': acc[1],
        'min': 0.0 if acc[0] == 0 else acc[2],
        'max': 0.0 if acc[0] == 0 else acc[3],
        'max_ts_ms': acc[4],
        'sample_item_id': acc[5],
    }


class CustomGcsShardReaderDoFn(beam.DoFn):
  """Reads JSONL shards referenced by a GCS manifest (B5-I2)."""
  def process(self, shard_uri: str):
    uri = shard_uri.strip()
    if not uri:
      return
    with filesystems.FileSystems.open(uri) as fh:
      for raw in fh:
        line = raw.decode('utf-8', errors='replace').strip()
        if line:
          yield parse_json_or_csv(line)


class CustomGcsArtifactWriterDoFn(beam.DoFn):
  """Writes idempotent per-bundle JSONL artifacts directly via FileSystems (B5/B6/B14)."""
  def __init__(self, output_prefix: str):
    self._prefix = output_prefix.rstrip('/')
    self._fh = None

  def start_bundle(self):
    self._fh = None

  def process(self, element: Dict[str, Any]):
    if self._fh is None:
      path = f'{self._prefix}/artifact-{uuid.uuid4().hex}.jsonl'
      self._fh = filesystems.FileSystems.create(path)
    self._fh.write((json.dumps(element) + '\n').encode('utf-8'))

  def finish_bundle(self):
    if self._fh is not None:
      self._fh.close()
      self._fh = None


def read_parquet_dicts(p, uri: str, name: str):
  return (
      p
      | f'{name}/ReadParquet' >> parquetio.ReadFromParquet(uri)
      | f'{name}/Normalize' >> beam.Map(normalize_dict))


def write_parquet_dicts(pcoll, output_uri: str, name: str):
  return (
      pcoll
      | f'{name}/NormalizeForParquet' >> beam.Map(normalize_dict)
      | f'{name}/WriteParquet' >> parquetio.WriteToParquet(
          file_path_prefix=f'{output_uri.rstrip("/")}/part',
          schema=pyarrow_benchmark_schema(),
          codec='snappy',
          file_name_suffix='.parquet'))


def read_bq_dicts(p, table_spec: str, method: str, name: str):
  bq_method = (
      bigquery.ReadFromBigQuery.Method.DIRECT_READ
      if method.upper() == 'DIRECT_READ'
      else bigquery.ReadFromBigQuery.Method.EXPORT)
  return (
      p
      | f'{name}/ReadBQ' >> bigquery.ReadFromBigQuery(
          table=table_spec, method=bq_method)
      | f'{name}/Normalize' >> beam.Map(normalize_dict))


def write_bq_dicts(
    pcoll,
    table_spec: str,
    *,
    method: str = 'FILE_LOADS',
    at_least_once: bool = False,
    triggering_frequency: Optional[int] = None,
    num_streams: Optional[int] = None,
    write_disposition: str = 'WRITE_TRUNCATE',
    name: str = 'WriteBQ',
):
  kwargs: Dict[str, Any] = {
      'table': table_spec,
      'schema': BENCHMARK_BQ_SCHEMA,
      'create_disposition': bigquery.BigQueryDisposition.CREATE_IF_NEEDED,
      'write_disposition': write_disposition,
      'method': method,
  }
  if method == bigquery.WriteToBigQuery.Method.STORAGE_WRITE_API:
    kwargs['use_at_least_once'] = at_least_once
    if not at_least_once:
      if triggering_frequency is not None:
        kwargs['triggering_frequency'] = triggering_frequency
      if num_streams is not None:
        kwargs['num_storage_api_streams'] = num_streams
  return (
      pcoll
      | f'{name}/NormalizeForBQ' >> beam.Map(normalize_dict)
      | f'{name}/WriteBQ' >> bigquery.WriteToBigQuery(**kwargs))


def write_jsonl_dlq(pcoll, dlq_uri: str, name: str):
  if not dlq_uri:
    return None
  return (
      pcoll
      | f'{name}/ToJson' >> beam.Map(json.dumps)
      | f'{name}/WriteDlq' >> textio.WriteToText(
          file_path_prefix=f'{dlq_uri.rstrip("/")}/dlq',
          file_name_suffix='.jsonl',
          num_shards=4))
