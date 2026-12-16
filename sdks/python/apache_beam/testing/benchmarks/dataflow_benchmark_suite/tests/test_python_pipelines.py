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
"""DirectRunner verification tests for Python analytical, ML, and streaming topologies."""

import json
import unittest

try:
  import apache_beam as beam
  from apache_beam import pvalue
  from apache_beam import window
  from apache_beam.testing.test_pipeline import TestPipeline
  from apache_beam.testing.util import assert_that
  from apache_beam.testing.util import equal_to
  from dataflow_benchmark_suite.pipelines import batch_analytical
  from dataflow_benchmark_suite.pipelines import batch_ml
  from dataflow_benchmark_suite.pipelines import common
  from dataflow_benchmark_suite.pipelines import streaming_pipelines
  HAS_BEAM = True
except ImportError:
  HAS_BEAM = False


@unittest.skipUnless(HAS_BEAM, 'apache_beam not installed in current Python environment')
class PythonPipelinesTest(unittest.TestCase):

  def _sample_dicts(self, n: int = 24, key_mod: int = 8):
    return [
        common.normalize_dict({
            'record_key': f'k_{i % key_mod}',
            'event_ts_ms': 1_700_000_000_000 + i * 1000,
            'customer_id': i % key_mod,
            'item_id': i % 6,
            'metric_value': float(i + 1),
            'category': i % 4,
            'payload': f'sample_payload_{i % 5}_abcdef',
        })
        for i in range(n)
    ]

  def test_batch_analytical_topologies(self):
    with TestPipeline() as p:
      store = p | 'Store' >> beam.Create(self._sample_dicts(20, 6))
      web = p | 'Web' >> beam.Create(self._sample_dicts(16, 6))
      cat = p | 'Cat' >> beam.Create(self._sample_dicts(16, 6))
      cust = p | 'Cust' >> beam.Create(self._sample_dicts(6, 6))
      item = p | 'Item' >> beam.Create(self._sample_dicts(6, 6))

      b1 = batch_analytical.apply_b1_map_only(store)
      b2 = batch_analytical.apply_b2_raw_gbk(store)
      b5 = batch_analytical.apply_b5_exact_and_lsh_dedup(store, minhash_size=16, lsh_bands=4)
      b6 = batch_analytical.apply_b6_compute_grid(
          p | 'B6In' >> beam.Create([
              {'record_key': 'b0', 'payload': 'ok', 'corrupt': False, 'cpu_ms': 0},
              {'record_key': 'b1', 'payload': 'bad', 'corrupt': True, 'cpu_ms': 0},
          ]),
          simulate_cpu=False)
      b7 = batch_analytical.apply_b7_deep_multi_join_dag(store, web, cat, cust, item)
      b8 = batch_analytical.apply_b8_three_way_cogbk(store, web, cat)
      b10_a, b10_b, _ = batch_analytical.apply_b10_flatten_multi_sink(store, web, cat, dlq_rate=0.05)

      assert_that(b1 | 'C1' >> beam.combiners.Count.Globally(), equal_to([20]), label='B1')
      assert_that(b2 | 'C2' >> beam.combiners.Count.Globally(), equal_to([20]), label='B2')
      assert_that(b5 | 'C5' >> beam.combiners.Count.Globally() | 'G5' >> beam.Map(lambda c: c > 0), equal_to([True]), label='B5')
      assert_that(b6.main | 'C6m' >> beam.combiners.Count.Globally(), equal_to([1]), label='B6m')
      assert_that(b6[batch_analytical.DLQ_TAG] | 'C6d' >> beam.combiners.Count.Globally(), equal_to([1]), label='B6d')
      assert_that(b7 | 'C7' >> beam.combiners.Count.Globally() | 'G7' >> beam.Map(lambda c: c > 0), equal_to([True]), label='B7')
      assert_that(b8 | 'C8' >> beam.combiners.Count.Globally() | 'G8' >> beam.Map(lambda c: c > 0), equal_to([True]), label='B8')
      assert_that(
          (b10_a, b10_b) | 'F10' >> beam.Flatten() | 'C10' >> beam.combiners.Count.Globally() | 'G10' >> beam.Map(lambda c: c > 0),
          equal_to([True]),
          label='B10')

  def test_batch_ml_topologies_b12_b14_b18(self):
    criteo_raw = [
        json.dumps({
            'label': i & 1,
            'ints': [i + k for k in range(13)],
            'cats': [f'c{j}_{i % 3}' for j in range(26)],
        }).encode('utf-8')
        for i in range(12)
    ]
    with TestPipeline() as p:
      train, ev = batch_ml.apply_b12_tft_two_phase(
          p | 'Criteo' >> beam.Create(criteo_raw), top_k_vocab=32)
      assert_that(
          (train, ev) | 'F12' >> beam.Flatten() | 'C12' >> beam.combiners.Count.Globally(),
          equal_to([12]),
          label='B12')

      uris = p | 'Uris' >> beam.Create([
          json.dumps({'uri': 'gs://bucket/img1.jpg', 'corrupt': False}),
          json.dumps({'uri': 'corrupt://bad', 'corrupt': True}),
      ])
      v_preds, v_dlq = batch_ml.apply_b14_vision_inference(uris, use_mock=True)
      assert_that(v_preds | 'C14v' >> beam.combiners.Count.Globally(), equal_to([1]), label='B14v')
      assert_that(v_dlq | 'C14vd' >> beam.combiners.Count.Globally(), equal_to([1]), label='B14vd')

      nlp_preds, _ = batch_ml.apply_b14_nlp_inference(
          p | 'Sent' >> beam.Create(self._sample_dicts(8, 8)),
          model_name='BAAI/bge-large-en-v1.5',
          use_mock=True)
      assert_that(nlp_preds | 'C14n' >> beam.combiners.Count.Globally(), equal_to([8]), label='B14n')

      b18_preds, b18_auc = batch_ml.apply_b18_cpu_ml_and_eval(
          p | 'B18In' >> beam.Create(self._sample_dicts(16, 8)), batch_size=8)
      assert_that(b18_preds | 'C18p' >> beam.combiners.Count.Globally(), equal_to([16]), label='B18p')
      assert_that(b18_auc | 'C18a' >> beam.combiners.Count.Globally(), equal_to([4]), label='B18a')

  def test_streaming_python_topologies_s1_s2_s8_s22(self):
    with TestPipeline() as p:
      rows = (
          p
          | 'Rows' >> beam.Create(self._sample_dicts(12, 4))
          | 'WithTs' >> beam.Map(
              lambda r: window.TimestampedValue(r, r['event_ts_ms'] / 1000.0)))
      s1 = streaming_pipelines.apply_s1_passthrough(rows)
      s2 = streaming_pipelines.apply_s2_streaming_gbk(rows, window_sec=60)
      lookup = pvalue.AsSingleton(p | 'Lookup' >> beam.Create([{'k_0': 'ref0'}]))
      s8_main, _ = streaming_pipelines.apply_s8_side_input_combine(rows, lookup, window_sec=60)

      raw_msgs = (
          p
          | 'RawMsgs' >> beam.Create([
              json.dumps(common.normalize_dict({'record_key': 'm1', 'payload': 'hello world'})).encode('utf-8'),
              json.dumps(common.normalize_dict({'record_key': 'm2', 'category': -1, 'payload': ''})).encode('utf-8'),
          ])
          | 'RawTs' >> beam.Map(lambda b: window.TimestampedValue(b, 1_700_000_000.0)))
      s22_1_p, s22_1_d = streaming_pipelines.apply_s22_distilbert_streaming(raw_msgs, use_mock=True)

      img_msgs = (
          p
          | 'ImgMsgs' >> beam.Create([
              json.dumps(common.normalize_dict({'record_key': 'i1', 'payload': 'gs://b/a.jpg'})).encode('utf-8'),
              json.dumps(common.normalize_dict({'record_key': 'i2', 'payload': 'corrupt://x'})).encode('utf-8'),
          ])
          | 'ImgTs' >> beam.Map(lambda b: window.TimestampedValue(b, 1_700_000_000.0)))
      s22_2_p, s22_2_d = streaming_pipelines.apply_s22_efficientnet_rightfit(img_msgs, use_mock=True)

      assert_that(s1 | 'M1' >> beam.Map(lambda _: 1), equal_to([1] * 12), label='S1')
      assert_that(s2 | 'M2' >> beam.Map(lambda _: 1), equal_to([1] * 12), label='S2')
      assert_that(s8_main | 'M8' >> beam.Map(lambda _: 1), equal_to([1] * 4), label='S8')
      assert_that(s22_1_p | 'M221p' >> beam.Map(lambda _: 1), equal_to([1]), label='S22_1_p')
      assert_that(s22_1_d | 'M221d' >> beam.Map(lambda _: 1), equal_to([1]), label='S22_1_d')
      assert_that(s22_2_p | 'M222p' >> beam.Map(lambda _: 1), equal_to([1]), label='S22_2_p')
      assert_that(s22_2_d | 'M222d' >> beam.Map(lambda _: 1), equal_to([1]), label='S22_2_d')


if __name__ == '__main__':
  unittest.main()
