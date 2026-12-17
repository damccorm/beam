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
"""Python analytical batch benchmark topologies: B1-I2, B2-I3, B5-I2, B6-I1..I2, B7-I3, B8-I2, B10-I2."""

import argparse
import hashlib
import json
import logging
import time
from typing import Any
from typing import Dict
from typing import Iterable
from typing import Tuple

import apache_beam as beam
from apache_beam import pvalue
from apache_beam.io import filesystems
from apache_beam.io import textio
from apache_beam.io.gcp import bigquery
from apache_beam.options.pipeline_options import PipelineOptions
from . import common

DLQ_TAG = 'dlq'
SECONDARY_TAG = 'secondary'


# ---------------------------------------------------------------------------
# Reusable topology transforms (directly testable on DirectRunner)
# ---------------------------------------------------------------------------

def apply_b1_map_only(pcoll):
  """B1-I2: Zero-shuffle map-only analytical pass-through."""
  def _transform(rec: Dict[str, Any]) -> Dict[str, Any]:
    key = rec['record_key']
    return {
        'record_key': key,
        'event_ts_ms': rec['event_ts_ms'],
        'customer_id': rec['customer_id'],
        'item_id': rec['item_id'],
        'metric_value': rec['metric_value'] * 1.05 + 0.01,
        'category': common.stable_hash64(key) % 64,
        'payload': rec['payload'],
    }
  return pcoll | 'B1/AnalyticalPassThrough' >> beam.Map(_transform)


def apply_b2_raw_gbk(pcoll):
  """B2-I3: Single-hop raw GroupByKey without pre-aggregation."""
  def _emit_grouped(kv: Tuple[str, Iterable[Dict[str, Any]]]):
    key, rows = kv
    seq = 0
    running = 0.0
    for r in rows:
      seq += 1
      running += r['metric_value']
      yield {
          'record_key': key,
          'event_ts_ms': r['event_ts_ms'],
          'customer_id': r['customer_id'],
          'item_id': r['item_id'],
          'metric_value': running / seq,
          'category': r['category'],
          'payload': r['payload'],
      }
  return (
      pcoll
      | 'B2/KeyByRecordKey' >> beam.Map(lambda r: (r['record_key'], r))
      | 'B2/GroupByKey' >> beam.GroupByKey()
      | 'B2/EmitGrouped' >> beam.FlatMap(_emit_grouped))


def apply_b5_exact_and_lsh_dedup(pcoll, minhash_size: int = 128, lsh_bands: int = 16):
  """B5-I2: Deep multi-stage Exact + MinHash LSH self-dedup (128 sigs, 16x8 bands)."""
  bands = max(4, lsh_bands)
  sig_size = max(bands, minhash_size)
  rows_per_band = max(1, sig_size // bands)

  def _pick_exact_canonical(kv):
    _, rows = kv
    best = None
    for r in rows:
      if best is None or r['record_key'] < best['record_key']:
        best = r
    if best is not None:
      yield best

  exact_deduped = (
      pcoll
      | 'B5/ExactFingerprint' >> beam.Map(
          lambda r: (hex(common.stable_hash64(r['payload'])), r))
      | 'B5/Stage1_ExactGBK' >> beam.GroupByKey()
      | 'B5/PickExactCanonical' >> beam.FlatMap(_pick_exact_canonical).with_output_types(Dict[str, Any]))

  def _emit_minhash_bands(rec: Dict[str, Any]):
    raw = rec['payload'].encode('utf-8')
    min_hashes = [(1 << 64) - 1] * sig_size
    limit = max(1, len(raw) - 4)
    step = max(1, limit // 64)
    for pos in range(0, limit, step):
      shingle = raw[pos:pos + 5]
      base = int.from_bytes(hashlib.blake2b(shingle, digest_size=8).digest(), 'big')
      for s in range(sig_size):
        cand = ((base ^ ((s + 1) * 0x9E3779B97F4A7C15)) * 0xBF58476D1CE4E5B9) & ((1 << 64) - 1)
        if cand < min_hashes[s]:
          min_hashes[s] = cand
    doc_id = rec['record_key']
    for b in range(bands):
      start = b * rows_per_band
      band_slice = min_hashes[start:start + rows_per_band]
      band_hash = hash(tuple(band_slice)) & ((1 << 64) - 1)
      yield (f'b{b}_{band_hash:x}', doc_id)

  def _emit_band_min(kv):
    _, ids = kv
    members = list(ids)
    if len(members) > 1:
      m = min(members)
      for doc_id in members:
        yield (doc_id, m)

  doc_clusters = exact_deduped | 'B5/InitClusterMap' >> beam.Map(
      lambda r: (r['record_key'], r['record_key']))
  band_candidates = (
      exact_deduped
      | 'B5/ComputeMinHashBands' >> beam.FlatMap(_emit_minhash_bands)
      | 'B5/Stage2_LshBandGBK' >> beam.GroupByKey()
      | 'B5/EmitBandMinCluster' >> beam.FlatMap(_emit_band_min))

  merged = (doc_clusters, band_candidates) | 'B5/FlattenClusters' >> beam.Flatten()
  for rnd in range(1, 5):
    reduced = (
        merged
        | f'B5/Stage{rnd + 2}_MinClusterGBK' >> beam.GroupByKey()
        | f'B5/PickMinCluster_R{rnd}' >> beam.Map(lambda kv: (kv[0], min(kv[1]))))
    merged = (
        reduced
        | f'B5/SwapKey_R{rnd}' >> beam.Map(lambda kv: (kv[1], kv[0]))
        | f'B5/Stage{rnd + 6}_HubGBK' >> beam.GroupByKey()
        | f'B5/ReassignHub_R{rnd}' >> beam.FlatMap(
            lambda kv: [(m, kv[0]) for m in kv[1]]))

  keyed_docs = exact_deduped | 'B5/KeyExactDocs' >> beam.Map(
      lambda r: (r['record_key'], r))

  def _filter_canonical(kv):
    key, groups = kv
    clusters = list(groups['clusters'])
    best = min(clusters) if clusters else key
    if best == key:
      for doc in groups['docs']:
        yield doc
        break

  return (
      {'docs': keyed_docs, 'clusters': merged}
      | 'B5/Stage12_DecisionCoGBK' >> beam.CoGroupByKey()
      | 'B5/FilterCanonical' >> beam.FlatMap(_filter_canonical))


class VariableCostBlobComputeDoFn(beam.DoFn):
  """B6-I1..I2: Variable-cost media/DICOM blob processor with 100x CPU variance & 1% DLQ."""
  def __init__(self, simulate_cpu: bool = True, max_cpu_ms: int = 5000):
    self._simulate_cpu = simulate_cpu
    self._max_cpu_ms = max_cpu_ms

  def process(self, manifest_entry: Dict[str, Any]):
    key = manifest_entry.get('record_key', '')
    corrupt = manifest_entry.get('corrupt', False) or manifest_entry.get('category', 0) < 0
    if corrupt:
      yield pvalue.TaggedOutput(DLQ_TAG, common.normalize_dict({
          'record_key': key,
          'category': -1,
          'payload': f'corrupt_blob:{manifest_entry.get("blob_uri", "")}',
      }))
      return

    blob_uri = manifest_entry.get('blob_uri', '')
    blob_bytes = b''
    if blob_uri:
      try:
        with filesystems.FileSystems.open(blob_uri) as fh:
          blob_bytes = fh.read()
      except Exception as exc:
        yield pvalue.TaggedOutput(DLQ_TAG, common.normalize_dict({
            'record_key': key,
            'category': -1,
            'payload': f'read_error:{exc}',
        }))
        return
    else:
      blob_bytes = manifest_entry.get('payload', '').encode('utf-8')

    # Deterministic 100x per-item CPU curve (50 ms .. 5 s when full scale, scaled down in tests)
    target_ms = int(manifest_entry.get('cpu_ms', 50))
    target_ms = min(target_ms, self._max_cpu_ms)
    digest = hashlib.sha256(blob_bytes).digest()
    if self._simulate_cpu and target_ms > 0:
      deadline = time.perf_counter() + (target_ms / 1000.0)
      while time.perf_counter() < deadline:
        digest = hashlib.sha256(digest).digest()

    yield common.normalize_dict({
        'record_key': key,
        'event_ts_ms': manifest_entry.get('event_ts_ms', 0),
        'customer_id': len(blob_bytes),
        'item_id': target_ms,
        'metric_value': float(len(blob_bytes)),
        'category': 0,
        'payload': digest.hex(),
    })


def apply_b6_compute_grid(manifest_pcoll, simulate_cpu: bool = True, max_cpu_ms: int = 5000):
  """B6-I1..I2: Reshuffle fusion break -> variable-cost blob ParDo -> main + DLQ."""
  return (
      manifest_pcoll
      | 'B6/ReshuffleLiquidSharding' >> beam.Reshuffle()
      | 'B6/ProcessBlobs' >> beam.ParDo(
          VariableCostBlobComputeDoFn(simulate_cpu=simulate_cpu, max_cpu_ms=max_cpu_ms)
      ).with_outputs(DLQ_TAG, main='main'))


def apply_b7_deep_multi_join_dag(store, web, catalog, customer, item):
  """B7-I3: Deep multi-join DAG with View.asMap item broadcast, chained CoGBK, Combine, Distinct."""
  item_map = pvalue.AsDict(
      item
      | 'B7/ItemKv' >> beam.Map(lambda r: (r['item_id'], r['payload'][:64]))
      | 'B7/DedupItem' >> beam.CombinePerKey(lambda vals: next(iter(vals))))

  def _enrich_store(r, lookup):
    desc = lookup.get(r['item_id'], 'unknown')
    return (r['customer_id'], {**r, 'payload': desc})

  enriched_store = store | 'B7/EnrichStoreSideInput' >> beam.Map(_enrich_store, item_map)
  cust_kv = customer | 'B7/KeyCust' >> beam.Map(lambda r: (r['customer_id'], r))

  def _join1(kv):
    cid, g = kv
    ctag = next((c['record_key'] for c in g['cust']), 'anon')
    for s in g['store']:
      yield (s['item_id'], {**s, 'customer_id': cid, 'payload': f"{ctag}|{s['payload']}"})

  j1 = (
      {'store': enriched_store, 'cust': cust_kv}
      | 'B7/Join1_StoreCust' >> beam.CoGroupByKey()
      | 'B7/Join1_Emit' >> beam.FlatMap(_join1))

  web_kv = web | 'B7/KeyWeb' >> beam.Map(lambda r: (r['item_id'], r))

  def _join2(kv):
    iid, g = kv
    w_rows = list(g['web'])
    w_avg = sum(w['metric_value'] for w in w_rows) / len(w_rows) if w_rows else 0.0
    emitted = False
    for s in g['left']:
      emitted = True
      yield (s['customer_id'], {**s, 'item_id': iid, 'metric_value': s['metric_value'] + w_avg})
    if not emitted and w_rows:
      yield (iid, common.normalize_dict({
          'record_key': f'web_only_{iid}', 'customer_id': iid, 'item_id': iid,
          'metric_value': sum(w['metric_value'] for w in w_rows), 'payload': 'web_only',
      }))

  j2 = (
      {'left': j1, 'web': web_kv}
      | 'B7/Join2_FullOuterWeb' >> beam.CoGroupByKey()
      | 'B7/Join2_Emit' >> beam.FlatMap(_join2))

  cat_kv = catalog | 'B7/KeyCat' >> beam.Map(lambda r: (r['customer_id'], r))

  def _join3(kv):
    cid, g = kv
    c_sum = sum(c['metric_value'] for c in g['cat'])
    for sw in g['sw']:
      yield {**sw, 'customer_id': cid, 'metric_value': sw['metric_value'] + c_sum}

  joined = (
      {'sw': j2, 'cat': cat_kv}
      | 'B7/Join3_Catalog' >> beam.CoGroupByKey()
      | 'B7/Join3_Emit' >> beam.FlatMap(_join3))

  combined = (
      joined
      | 'B7/KeyComb1' >> beam.Map(lambda r: (r['record_key'], r))
      | 'B7/Comb1' >> beam.CombinePerKey(common.MetricStatsCombineFn())
      | 'B7/Comb1ToDict' >> beam.Map(lambda kv: common.normalize_dict({
          'record_key': kv[0], 'event_ts_ms': kv[1]['max_ts_ms'],
          'customer_id': kv[1]['count'], 'item_id': kv[1]['sample_item_id'],
          'metric_value': kv[1]['sum'], 'payload': 'b7_s1',
      }))
      | 'B7/DistinctJson' >> beam.Map(json.dumps)
      | 'B7/Distinct' >> beam.Distinct()
      | 'B7/FromJson' >> beam.Map(json.loads))

  return (
      combined
      | 'B7/KeyFinal' >> beam.Map(lambda r: (f"cust_{r['customer_id'] % 50000}", r))
      | 'B7/FinalCombine' >> beam.CombinePerKey(common.MetricStatsCombineFn())
      | 'B7/FinalFormat' >> beam.Map(lambda kv: common.normalize_dict({
          'record_key': kv[0], 'event_ts_ms': kv[1]['max_ts_ms'],
          'customer_id': kv[1]['count'], 'item_id': kv[1]['sample_item_id'],
          'metric_value': kv[1]['sum'], 'payload': 'b7_dag',
      })))


def apply_b8_three_way_cogbk(store, web, catalog):
  """B8-I2: Shallow 3-way CoGroupByKey across store_sales + web_sales + catalog_sales."""
  def _agg(kv):
    cid, g = kv
    c1 = c2 = c3 = 0
    total = 0.0
    max_ts = 0
    for r in g['store']:
      c1 += 1
      total += r['metric_value']
      max_ts = max(max_ts, r['event_ts_ms'])
    for r in g['web']:
      c2 += 1
      total += r['metric_value']
      max_ts = max(max_ts, r['event_ts_ms'])
    for r in g['cat']:
      c3 += 1
      total += r['metric_value']
      max_ts = max(max_ts, r['event_ts_ms'])
    return common.normalize_dict({
        'record_key': f'cust_{cid}',
        'event_ts_ms': max_ts,
        'customer_id': cid,
        'item_id': c1 + c2 + c3,
        'metric_value': total,
        'category': (1 if c1 else 0) + (2 if c2 else 0) + (4 if c3 else 0),
        'payload': f's={c1},w={c2},c={c3}',
    })

  return (
      {
          'store': store | 'B8/KeyStore' >> beam.Map(lambda r: (r['customer_id'], r)),
          'web': web | 'B8/KeyWeb' >> beam.Map(lambda r: (r['customer_id'], r)),
          'cat': catalog | 'B8/KeyCat' >> beam.Map(lambda r: (r['customer_id'], r)),
      }
      | 'B8/ThreeWayCoGBK' >> beam.CoGroupByKey()
      | 'B8/Aggregate' >> beam.Map(_agg))


def apply_b10_flatten_multi_sink(src1, src2, src3, dlq_rate: float = 0.005):
  """B10-I2: Multi-source Flatten -> DLQ split -> 2-stage Combine -> Reshuffle -> 50/50 sinks."""
  class _ValidateDlq(beam.DoFn):
    def process(self, r):
      bucket = common.stable_hash64(r['record_key']) % 10000
      if r['category'] < 0 or bucket < int(round(dlq_rate * 10000)):
        yield pvalue.TaggedOutput(DLQ_TAG, r)
      else:
        yield r

  class _Split5050(beam.DoFn):
    def process(self, r):
      if (common.stable_hash64(r['record_key']) & 1) == 0:
        yield r
      else:
        yield pvalue.TaggedOutput(SECONDARY_TAG, r)

  validated = (
      (src1, src2, src3)
      | 'B10/Flatten' >> beam.Flatten()
      | 'B10/Validate' >> beam.ParDo(_ValidateDlq()).with_outputs(DLQ_TAG, main='main'))

  stage1 = (
      validated.main
      | 'B10/KeyS1' >> beam.Map(lambda r: (r['record_key'], r))
      | 'B10/CombS1' >> beam.CombinePerKey(common.MetricStatsCombineFn())
      | 'B10/S1ToDict' >> beam.Map(lambda kv: common.normalize_dict({
          'record_key': kv[0], 'event_ts_ms': kv[1]['max_ts_ms'],
          'customer_id': kv[1]['count'], 'item_id': kv[1]['sample_item_id'],
          'metric_value': kv[1]['sum'], 'payload': 'b10_s1',
      })))

  stage2 = (
      stage1
      | 'B10/KeyS2' >> beam.Map(lambda r: (f"item_{r['item_id']}", r))
      | 'B10/CombS2' >> beam.CombinePerKey(common.MetricStatsCombineFn())
      | 'B10/S2ToDict' >> beam.Map(lambda kv: common.normalize_dict({
          'record_key': kv[0], 'event_ts_ms': kv[1]['max_ts_ms'],
          'customer_id': kv[1]['count'], 'item_id': kv[1]['sample_item_id'],
          'metric_value': kv[1]['sum'], 'payload': 'b10_s2',
      }))
      | 'B10/Reshuffle' >> beam.Reshuffle())

  sinks = stage2 | 'B10/Split5050' >> beam.ParDo(_Split5050()).with_outputs(
      SECONDARY_TAG, main='main')
  return sinks.main, sinks[SECONDARY_TAG], validated[DLQ_TAG]


def main(argv=None):
  parser = argparse.ArgumentParser()
  parser.add_argument('--benchmark_id', required=True)
  parser.add_argument('--topology', required=True)
  parser.add_argument('--input_uri', default='')
  parser.add_argument('--secondary_input_uri', default='')
  parser.add_argument('--tertiary_input_uri', default='')
  parser.add_argument('--side_input_uri', default='')
  parser.add_argument('--side_input_item_uri', default='')
  parser.add_argument('--output_uri', default='')
  parser.add_argument('--dlq_uri', default='')
  parser.add_argument('--bq_input_table', default='')
  parser.add_argument('--bq_input_tables', default='')
  parser.add_argument('--bq_output_table', default='')
  parser.add_argument('--bq_output_table_prefix', default='')
  parser.add_argument('--minhash_size', type=int, default=128)
  parser.add_argument('--lsh_bands', type=int, default=16)
  parser.add_argument('--dlq_rate', type=float, default=0.005)
  parser.add_argument('--async_submit', action='store_true')
  known_args, pipeline_args = parser.parse_known_args(argv)

  options = PipelineOptions(pipeline_args, save_main_session=True)
  with common.enter_xlang_context(options):
    p = beam.Pipeline(options=options)
    topo = known_args.topology.upper()

    if topo == 'B1':
      inp = common.read_parquet_dicts(p, known_args.input_uri, 'B1')
      out = apply_b1_map_only(inp)
      common.write_parquet_dicts(out, known_args.output_uri, 'B1')
    elif topo == 'B2':
      inp = common.read_bq_dicts(p, known_args.bq_input_table, 'DIRECT_READ', 'B2')
      out = apply_b2_raw_gbk(inp)
      common.write_bq_dicts(
          out,
          known_args.bq_output_table,
          method=bigquery.WriteToBigQuery.Method.STORAGE_WRITE_API,
          at_least_once=False,
          name='B2/BqSwa')
    elif topo == 'B5':
      inp = (
          p
          | 'B5/ReadManifest' >> textio.ReadFromText(known_args.input_uri)
          | 'B5/ReshuffleShards' >> beam.Reshuffle()
          | 'B5/ReadCustomShards' >> beam.ParDo(common.CustomGcsShardReaderDoFn()))
      out = apply_b5_exact_and_lsh_dedup(inp, known_args.minhash_size, known_args.lsh_bands)
      _ = out | 'B5/CustomSink' >> beam.ParDo(
          common.CustomGcsArtifactWriterDoFn(known_args.output_uri))
    elif topo == 'B6':
      manifest = (
          p
          | 'B6/ReadManifest' >> textio.ReadFromText(known_args.input_uri)
          | 'B6/ParseManifest' >> beam.Map(json.loads))
      res = apply_b6_compute_grid(manifest)
      _ = res.main | 'B6/CustomArtifactSink' >> beam.ParDo(
          common.CustomGcsArtifactWriterDoFn(known_args.output_uri))
      common.write_jsonl_dlq(res[DLQ_TAG], known_args.dlq_uri, 'B6')
    elif topo == 'B7':
      store = common.read_parquet_dicts(p, known_args.input_uri, 'B7/Store')
      web = common.read_parquet_dicts(p, known_args.secondary_input_uri, 'B7/Web')
      cat = common.read_parquet_dicts(p, known_args.tertiary_input_uri, 'B7/Catalog')
      cust = common.read_parquet_dicts(p, known_args.side_input_uri, 'B7/Customer')
      item = common.read_parquet_dicts(p, known_args.side_input_item_uri, 'B7/Item')
      out = apply_b7_deep_multi_join_dag(store, web, cat, cust, item)
      common.write_parquet_dicts(out, known_args.output_uri, 'B7/ParquetSink')
      if known_args.bq_output_table:
        common.write_bq_dicts(
            out, known_args.bq_output_table, method='FILE_LOADS', name='B7/BqSink')
    elif topo == 'B8':
      store = common.read_parquet_dicts(p, known_args.input_uri, 'B8/Store')
      web = common.read_parquet_dicts(p, known_args.secondary_input_uri, 'B8/Web')
      cat = common.read_parquet_dicts(p, known_args.tertiary_input_uri, 'B8/Catalog')
      out = apply_b8_three_way_cogbk(store, web, cat)
      common.write_parquet_dicts(out, known_args.output_uri, 'B8/ParquetSink')
    elif topo == 'B10':
      tables = [t.strip() for t in known_args.bq_input_tables.split(',') if t.strip()]
      t1 = tables[0] if len(tables) > 0 else known_args.bq_input_table
      t2 = tables[1] if len(tables) > 1 else t1
      t3 = tables[2] if len(tables) > 2 else t1
      s1 = common.read_bq_dicts(p, t1, 'DIRECT_READ', 'B10/Read1')
      s2 = common.read_bq_dicts(p, t2, 'DIRECT_READ', 'B10/Read2')
      s3 = common.read_bq_dicts(p, t3, 'DIRECT_READ', 'B10/Read3')
      sink_a, sink_b, dlq = apply_b10_flatten_multi_sink(s1, s2, s3, known_args.dlq_rate)
      prefix = known_args.bq_output_table_prefix or known_args.bq_output_table
      common.write_bq_dicts(sink_a, f'{prefix}_sink_a', method='FILE_LOADS', name='B10/BqA')
      common.write_bq_dicts(sink_b, f'{prefix}_sink_b', method='FILE_LOADS', name='B10/BqB')
      common.write_jsonl_dlq(dlq, known_args.dlq_uri, 'B10')
    else:
      raise ValueError(f'Unsupported Python analytical batch topology: {topo}')

    result = p.run()
  if hasattr(result, 'job_id'):
    print(f'SUBMITTED_JOB_ID={result.job_id()}')
  if not known_args.async_submit:
    result.wait_until_finish()


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  main()
