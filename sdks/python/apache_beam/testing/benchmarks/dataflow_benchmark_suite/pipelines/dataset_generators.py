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
"""Python batch dataset materializers (Criteo, Media/DICOM, ImageNet 1M, Sentences 2M) and streaming corpus replayers."""

import argparse
import json
import logging

import apache_beam as beam
from apache_beam.io import filesystems
from apache_beam.io import textio
from apache_beam.io import tfrecordio
from apache_beam.io.gcp import pubsub
from apache_beam.options.pipeline_options import PipelineOptions
from . import common
from apache_beam.transforms.periodicsequence import PeriodicImpulse


def materialize_criteo(p, base_uri: str, scale: str):
  """Generates scaled Kaggle Criteo dataset in both TFRecord (GZIP) and Parquet (Snappy)."""
  num_rows = 750_000_000 if scale == 'full' else (10_000 if scale == 'small' else 500)
  parts = min(500, max(4, num_rows // 250))
  per_part = max(1, num_rows // parts)

  def _gen_criteo(part_id: int):
    base = part_id * per_part
    for i in range(per_part):
      idx = base + i
      label = int(common.stable_hash64(f'lbl_{idx}') & 1)
      ints = [int((idx * (k + 3) + k) % 10000) for k in range(13)]
      cats = [f'c{j}_{(idx + j * 13) % 50000:x}' for j in range(26)]
      yield {'idx': idx, 'label': label, 'ints': ints, 'cats': cats}

  rows = (
      p
      | 'Criteo/CreateParts' >> beam.Create(list(range(parts)))
      | 'Criteo/Reshuffle' >> beam.Reshuffle()
      | 'Criteo/Gen' >> beam.FlatMap(_gen_criteo))

  _ = (
      rows
      | 'Criteo/ToTFRecordBytes' >> beam.Map(lambda r: json.dumps(r).encode('utf-8'))
      | 'Criteo/WriteTFRecord' >> tfrecordio.WriteToTFRecord(
          f'{base_uri.rstrip("/")}/kaggle_criteo_scaled/tfrecord/part',
          file_name_suffix='.tfrecord.gz'))

  parquet_rows = rows | 'Criteo/ToParquetDict' >> beam.Map(lambda r: common.normalize_dict({
      'record_key': f"criteo_{r['idx']}",
      'event_ts_ms': 1_700_000_000_000 + r['idx'],
      'customer_id': r['label'],
      'item_id': r['ints'][0],
      'metric_value': float(sum(r['ints'])),
      'category': r['idx'] % 16,
      'payload': ','.join(r['cats'][:8]),
  }))
  common.write_parquet_dicts(
      parquet_rows, f'{base_uri.rstrip("/")}/kaggle_criteo_scaled/parquet', 'Criteo/Parquet')


def materialize_media_dicom(p, base_uri: str, scale: str):
  """Generates binary media/DICOM blobs + JSONL manifest (1% corrupt DLQ, 100x CPU variance)."""
  num_blobs = 100_000 if scale == 'full' else (200 if scale == 'small' else 24)
  blob_size = 2 * 1024 * 1024 if scale == 'full' else 8192
  prefix = f'{base_uri.rstrip("/")}/synthetic_media_dicom_blobs'

  def _write_blob(idx: int):
    corrupt = (idx % 100) == 0
    # Log-normal-like 100x CPU variance: 50 ms .. 5000 ms (scaled down for small/smoke)
    cpu_ms = 50 + int(((idx * 37) % 100) ** 2 * 0.495) if scale == 'full' else (10 + (idx % 5) * 10)
    uri = f'{prefix}/blobs/blob-{idx:06d}.bin'
    if not corrupt:
      with filesystems.FileSystems.create(uri) as fh:
        fh.write(common.make_payload(idx, blob_size).encode('utf-8'))
    return json.dumps({
        'record_key': f'blob_{idx:06d}',
        'event_ts_ms': 1_700_000_000_000 + idx,
        'blob_uri': uri,
        'corrupt': corrupt,
        'cpu_ms': cpu_ms,
        'category': -1 if corrupt else (idx % 8),
    })

  _ = (
      p
      | 'Media/CreateIds' >> beam.Create(list(range(num_blobs)))
      | 'Media/Reshuffle' >> beam.Reshuffle()
      | 'Media/WriteBlobs' >> beam.Map(_write_blob)
      | 'Media/WriteManifest' >> textio.WriteToText(
          f'{prefix}/manifest', file_name_suffix='.jsonl', num_shards=1))


def materialize_ml_corpora(p, dataset_id: str, base_uri: str, bq_dataset: str, scale: str):
  """Replicates ImageNet 50k -> 1M URI manifest or Sentences 50k -> 2M BigQuery table."""
  if dataset_id == 'imagenet_1m_jpegs':
    reps = 20 if scale == 'full' else 1
    seed = 'gs://apache-beam-ml/testing/inputs/it_imagenet_validation_inputs.txt'
    def _replicate(line: str):
      uri = line.strip()
      if not uri:
        return
      for r in range(reps):
        corrupt = ((common.stable_hash64(f'{uri}:{r}') % 100) == 0)
        yield json.dumps({'uri': 'corrupt://invalid' if corrupt else uri, 'corrupt': corrupt})
    _ = (
        p
        | 'ImageNet/ReadSeed' >> textio.ReadFromText(seed)
        | 'ImageNet/Replicate' >> beam.FlatMap(_replicate)
        | 'ImageNet/WriteManifest' >> textio.WriteToText(
            f'{base_uri.rstrip("/")}/imagenet_1m_jpegs/manifest', file_name_suffix='.jsonl'))
  elif dataset_id == 'sentences_2m_nlp':
    reps = 40 if scale == 'full' else 1
    seed = 'gs://apache-beam-ml/testing/inputs/sentences_50k.txt'
    def _replicate_sent(line: str):
      txt = line.strip()
      if not txt:
        return
      for r in range(reps):
        h = common.stable_hash64(f'{txt}:{r}')
        malformed = (h % 200) == 0
        yield common.normalize_dict({
            'record_key': f'sent_{h:x}',
            'event_ts_ms': 1_700_000_000_000 + (h % 1_000_000),
            'customer_id': h % 2_000_000,
            'item_id': r,
            'metric_value': float(len(txt)),
            'category': -1 if malformed else 0,
            'payload': '' if malformed else txt,
        })
    rows = (
        p
        | 'Sentences/ReadSeed' >> textio.ReadFromText(seed)
        | 'Sentences/Replicate' >> beam.FlatMap(_replicate_sent))
    if bq_dataset:
      common.write_bq_dicts(rows, f'{bq_dataset}.sentences_2m_nlp', method='FILE_LOADS', name='Sentences/BQ')
    else:
      common.write_parquet_dicts(rows, f'{base_uri.rstrip("/")}/sentences_2m_nlp', 'Sentences/Parquet')


def run_streaming_corpus_replayer(
    p, *, seed_uri: str, pubsub_topic: str, rate_mps: int, dlq_rate: float):
  """External out-of-band corpus replayer for S22-I1 (Sentences 50k) and S22-I2 (ImageNet URIs)."""
  class _ReplayChunk(beam.DoFn):
    def setup(self):
      with filesystems.FileSystems.open(seed_uri) as fh:
        self._lines = [l.decode('utf-8', errors='replace').strip() for l in fh if l.strip()]
      if not self._lines:
        self._lines = ['sample sentence']
      self._idx = 0

    def process(self, tick):
      batch_count = max(1, rate_mps // 10)
      for _ in range(batch_count):
        line = self._lines[self._idx % len(self._lines)]
        self._idx += 1
        malformed = (self._idx % max(1, int(round(1.0 / max(1e-6, dlq_rate))))) == 0
        rec = common.normalize_dict({
            'record_key': f'replay_{int(tick)}_{self._idx}',
            'event_ts_ms': int(tick * 1000),
            'category': -1 if malformed else 0,
            'payload': '' if malformed else line,
        })
        yield json.dumps(rec).encode('utf-8')

  _ = (
      p
      | 'Replay/Tick100ms' >> PeriodicImpulse(fire_interval=0.1)
      | 'Replay/EmitCorpus' >> beam.ParDo(_ReplayChunk())
      | 'Replay/PublishPubsub' >> pubsub.WriteToPubSub(topic=pubsub_topic))


def main(argv=None):
  parser = argparse.ArgumentParser()
  parser.add_argument('--dataset_id', required=True)
  parser.add_argument('--dataset_base_uri', default='')
  parser.add_argument('--bq_dataset', default='')
  parser.add_argument('--pubsub_output_topic', default='')
  parser.add_argument('--rate_mps', type=int, default=750)
  parser.add_argument('--dlq_rate', type=float, default=0.01)
  parser.add_argument('--scale', choices=['smoke', 'small', 'full'], default='small')
  parser.add_argument('--async_submit', action='store_true')
  known_args, pipeline_args = parser.parse_known_args(argv)

  is_replay = known_args.dataset_id in ('replayed_sentences_50k', 'replayed_imagenet_50k_uris')
  options = PipelineOptions(pipeline_args, streaming=is_replay, save_main_session=True)
  with common.enter_xlang_context(options):
    p = beam.Pipeline(options=options)

    if known_args.dataset_id == 'kaggle_criteo_scaled':
      materialize_criteo(p, known_args.dataset_base_uri, known_args.scale)
    elif known_args.dataset_id == 'synthetic_media_dicom_blobs':
      materialize_media_dicom(p, known_args.dataset_base_uri, known_args.scale)
    elif known_args.dataset_id in ('imagenet_1m_jpegs', 'sentences_2m_nlp'):
      materialize_ml_corpora(
          p, known_args.dataset_id, known_args.dataset_base_uri, known_args.bq_dataset, known_args.scale)
    elif known_args.dataset_id == 'replayed_sentences_50k':
      run_streaming_corpus_replayer(
          p,
          seed_uri='gs://apache-beam-ml/testing/inputs/sentences_50k.txt',
          pubsub_topic=known_args.pubsub_output_topic,
          rate_mps=known_args.rate_mps,
          dlq_rate=0.005)
    elif known_args.dataset_id == 'replayed_imagenet_50k_uris':
      run_streaming_corpus_replayer(
          p,
          seed_uri='gs://apache-beam-ml/testing/inputs/it_imagenet_validation_inputs.txt',
          pubsub_topic=known_args.pubsub_output_topic,
          rate_mps=known_args.rate_mps,
          dlq_rate=0.01)
    else:
      raise ValueError(f'Unsupported Python dataset_id: {known_args.dataset_id}')

    result = p.run()
  if hasattr(result, 'job_id'):
    print(f'SUBMITTED_JOB_ID={result.job_id()}')
  if not known_args.async_submit:
    result.wait_until_finish()


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  main()
