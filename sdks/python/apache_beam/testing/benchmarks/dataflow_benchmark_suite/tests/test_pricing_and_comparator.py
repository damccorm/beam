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
"""Tests for Dataflow pricing calculation, metrics parsing, and A/B comparator."""

import json
import os
import tempfile
import unittest

from dataflow_benchmark_suite.catalog import BENCHMARKS_BY_ID
from dataflow_benchmark_suite.catalog import SchedulingMode
from dataflow_benchmark_suite.catalog import SuiteKind
from dataflow_benchmark_suite.comparator import compare_runs
from dataflow_benchmark_suite.comparator import render_markdown_report
from dataflow_benchmark_suite.comparator import render_terminal_table
from dataflow_benchmark_suite.comparator import write_comparison_artifacts
from dataflow_benchmark_suite.metrics_collector import build_job_run_metrics
from dataflow_benchmark_suite.pricing import calculate_dataflow_cost


class PricingAndComparatorTest(unittest.TestCase):

  def test_batch_and_flexrs_and_gpu_pricing(self):
    sys_metrics = {
        'TotalVcpuTime': 3600.0 * 10,  # 10 vCPU-hr -> $0.56 on-demand
        'TotalMemoryUsage': 3600.0 * 1024.0 * 40,  # 40 GiB-hr -> $0.14228
        'BillableShuffleDataProcessed': 100.0,  # 100 GiB -> $1.10
        'TotalHyperdiskBalancedUsage': 3600.0 * 100.0,  # 100 GB-hr -> $0.0137
    }
    od = calculate_dataflow_cost(sys_metrics, suite=SuiteKind.BATCH)
    self.assertAlmostEqual(od.vcpu_cost_usd, 0.56, places=5)
    self.assertAlmostEqual(od.memory_cost_usd, 40 * 0.003557, places=5)
    self.assertAlmostEqual(od.shuffle_or_streaming_cost_usd, 1.10, places=5)
    self.assertAlmostEqual(od.disk_cost_usd, 0.0137, places=5)

    flex = calculate_dataflow_cost(
        sys_metrics, suite=SuiteKind.BATCH, scheduling_mode=SchedulingMode.FLEXRS)
    self.assertAlmostEqual(flex.vcpu_cost_usd, 0.56 * 0.60, places=5)
    self.assertAlmostEqual(flex.memory_cost_usd, 40 * 0.003557 * 0.60, places=5)

    gpu_metrics = dict(sys_metrics, TotalGpuTime=7200.0)  # 2 GPU-hr
    gpu_cost = calculate_dataflow_cost(
        gpu_metrics, suite=SuiteKind.BATCH, gpu_type='nvidia-tesla-t4')
    self.assertAlmostEqual(gpu_cost.gpu_cost_usd, 2 * 0.42, places=5)

  def test_streaming_secu_vs_volume_fallback(self):
    with_secu = calculate_dataflow_cost(
        {
            'TotalVcpuTime': 3600.0,
            'TotalMemoryUsage': 3600.0 * 1024.0 * 4.0,
            'TotalSeCuUsage': 10.0,
            'TotalStreamingDataProcessed': 500.0,  # Ignored when SECU present
        },
        suite=SuiteKind.STREAMING)
    self.assertAlmostEqual(with_secu.shuffle_or_streaming_cost_usd, 10.0 * 0.089, places=5)

    vol_only = calculate_dataflow_cost(
        {
            'TotalVcpuTime': 3600.0,
            'TotalStreamingDataProcessed': 100.0,
        },
        suite=SuiteKind.STREAMING)
    self.assertAlmostEqual(vol_only.shuffle_or_streaming_cost_usd, 100.0 * 0.018, places=5)

  def test_metrics_extraction_and_ab_comparison_report(self):
    spec = BENCHMARKS_BY_ID['B1-I1']

    def _make_run(sha: str, vcpu_s: float, end_min: int, shuffle_gb: float, job_id: str):
      return build_job_run_metrics(
          spec=spec,
          sha=sha,
          repetition=1,
          project='apache-beam-testing',
          region='us-central1',
          job_info={
              'id': job_id,
              'currentState': 'JOB_STATE_DONE',
              'startTime': '2026-12-16T10:00:00Z',
              'currentStateTime': f'2026-12-16T10:{end_min:02d}:00Z',
          },
          metrics_response={
              'metrics': [
                  {'name': {'origin': 'dataflow/v1b3', 'name': 'TotalVcpuTime', 'context': {}}, 'scalar': vcpu_s},
                  {'name': {'origin': 'dataflow/v1b3', 'name': 'TotalMemoryUsage', 'context': {}}, 'scalar': vcpu_s * 4096.0},
                  {'name': {'origin': 'dataflow/v1b3', 'name': 'BillableShuffleDataProcessed', 'context': {}}, 'scalar': shuffle_gb},
              ]
          },
          messages=[
              {'time': '2026-12-16T10:02:00Z', 'messageText': 'All workers have finished the startup processes and began to receive work requests'},
              {'time': f'2026-12-16T10:{end_min - 1:02d}:00Z', 'messageText': 'Stopping worker pool'},
          ],
      )

    run_a = _make_run('aaaa1111aaaa1111', 10000.0, 20, 50.0, 'job-a-1')
    run_b = _make_run('bbbb2222bbbb2222', 8000.0, 16, 50.0, 'job-b-1')

    self.assertEqual(run_a.e2e_runtime_sec, 1200.0)
    self.assertEqual(run_a.active_worker_runtime_sec, 1020.0)
    self.assertEqual(run_a.boot_teardown_sec, 180.0)

    comps = compare_runs('aaaa1111aaaa1111', 'bbbb2222bbbb2222', [run_a], [run_b])
    self.assertEqual(len(comps), 1)
    c = comps[0]
    self.assertAlmostEqual(c.vcpu_delta_pct, -20.0, places=2)
    self.assertAlmostEqual(c.e2e_runtime_delta_pct, -20.0, places=2)
    self.assertLess(c.cost_delta_pct, 0.0)

    md = render_markdown_report('aaaa1111aaaa1111', 'bbbb2222bbbb2222', comps)
    self.assertIn('B1-I1', md)
    self.assertIn('-20.00%', md)

    term = render_terminal_table('aaaa1111aaaa1111', 'bbbb2222bbbb2222', comps)
    self.assertIn('TOTAL', term)
    self.assertIn('GEOMEAN', term)

    with tempfile.TemporaryDirectory() as tmpdir:
      out = write_comparison_artifacts(
          tmpdir, 'aaaa1111aaaa1111', 'bbbb2222bbbb2222', comps, [run_a], [run_b])
      for path in out.values():
        self.assertTrue(os.path.exists(path))
      with open(out['json'], 'r', encoding='utf-8') as f:
        parsed = json.load(f)
      self.assertEqual(parsed['summary']['overall']['count'], 1)

  def test_failed_and_cancelled_runs_excluded_from_deltas_and_summary(self):
    spec_ok = BENCHMARKS_BY_ID['B1-I1']
    spec_fail = BENCHMARKS_BY_ID['B14-I2']
    spec_cancel = BENCHMARKS_BY_ID['S9-I2']

    def _make(spec, sha, state, vcpu_s, end_min, job_id):
      return build_job_run_metrics(
          spec=spec,
          sha=sha,
          repetition=1,
          project='apache-beam-testing',
          region='us-central1',
          job_info={
              'id': job_id,
              'currentState': state,
              'startTime': '2026-12-16T10:00:00Z',
              'currentStateTime': f'2026-12-16T10:{end_min:02d}:00Z',
          },
          metrics_response={
              'metrics': [
                  {'name': {'origin': 'dataflow/v1b3', 'name': 'TotalVcpuTime', 'context': {}}, 'scalar': vcpu_s},
                  {'name': {'origin': 'dataflow/v1b3', 'name': 'TotalMemoryUsage', 'context': {}}, 'scalar': vcpu_s * 4096.0},
              ]
          },
      )

    runs_a = [
        _make(spec_ok, 'aaaa1111', 'JOB_STATE_DONE', 1000.0, 10, 'ok-a'),
        _make(spec_fail, 'aaaa1111', 'JOB_STATE_DONE', 1000.0, 10, 'fail-a'),
        _make(spec_cancel, 'aaaa1111', 'JOB_STATE_DRAINED', 1000.0, 10, 'cancel-a'),
    ]
    runs_b = [
        _make(spec_ok, 'bbbb2222', 'JOB_STATE_DONE', 1100.0, 11, 'ok-b'),
        _make(spec_fail, 'bbbb2222', 'JOB_STATE_FAILED', 200.0, 2, 'fail-b'),
        _make(spec_cancel, 'bbbb2222', 'JOB_STATE_CANCELLED', 500.0, 5, 'cancel-b'),
    ]

    comps = compare_runs('aaaa1111', 'bbbb2222', runs_a, runs_b)
    by_id = {c.benchmark_id: c for c in comps}

    self.assertTrue(by_id['B1-I1'].is_valid)
    self.assertEqual(by_id['B1-I1'].status, 'OK')
    self.assertAlmostEqual(by_id['B1-I1'].vcpu_delta_pct, 10.0, places=2)

    self.assertFalse(by_id['B14-I2'].is_valid)
    self.assertEqual(by_id['B14-I2'].status, 'PARTIAL')
    self.assertIsNone(by_id['B14-I2'].vcpu_delta_pct)
    self.assertIsNone(by_id['B14-I2'].e2e_runtime_delta_pct)
    self.assertIsNone(by_id['B14-I2'].cost_delta_pct)

    self.assertFalse(by_id['S9-I2'].is_valid)
    self.assertEqual(by_id['S9-I2'].status, 'PARTIAL')
    self.assertIsNone(by_id['S9-I2'].vcpu_delta_pct)

    md = render_markdown_report('aaaa1111', 'bbbb2222', comps)
    self.assertIn('## Failed / Excluded Benchmarks', md)
    self.assertIn('B14-I2', md)
    self.assertIn('JOB_STATE_FAILED', md)

    term = render_terminal_table('aaaa1111', 'bbbb2222', comps)
    self.assertIn('EXCLUDED FROM TOTALS/GEOMEAN (2)', term)
    self.assertIn('B14-I2(PARTIAL)', term)

    from dataflow_benchmark_suite.comparator import compute_summary
    summary = compute_summary(comps)
    self.assertEqual(summary['overall']['count'], 1)
    self.assertEqual(summary['excluded_count'], 2)
    self.assertAlmostEqual(summary['overall']['total_vcpu_sec_a'], 1000.0, places=2)
    self.assertAlmostEqual(summary['overall']['total_vcpu_sec_b'], 1100.0, places=2)
    self.assertAlmostEqual(summary['overall']['geomean_vcpu_delta_pct'], 10.0, places=2)

  def test_streaming_throughput_normalized_metrics(self):
    spec = BENCHMARKS_BY_ID['S6-I1']

    def _make_stream(sha, vcpu_s, gib, job_id):
      return build_job_run_metrics(
          spec=spec,
          sha=sha,
          repetition=1,
          project='apache-beam-testing',
          region='us-central1',
          job_info={
              'id': job_id,
              'currentState': 'JOB_STATE_DRAINED',
              'startTime': '2026-12-16T10:00:00Z',
              'currentStateTime': '2026-12-16T10:10:00Z',
          },
          metrics_response={
              'metrics': [
                  {'name': {'origin': 'dataflow/v1b3', 'name': 'TotalVcpuTime', 'context': {}}, 'scalar': vcpu_s},
                  {'name': {'origin': 'dataflow/v1b3', 'name': 'TotalMemoryUsage', 'context': {}}, 'scalar': vcpu_s * 4096.0},
                  {'name': {'origin': 'dataflow/v1b3', 'name': 'TotalStreamingDataProcessed', 'context': {}}, 'scalar': gib},
              ]
          },
      )

    run_a = _make_stream('aaaa1111', 2000.0, 20.0, 's6-a')
    run_b = _make_stream('bbbb2222', 1800.0, 20.0, 's6-b')
    comps = compare_runs('aaaa1111', 'bbbb2222', [run_a], [run_b])
    c = comps[0]
    self.assertTrue(c.is_valid)
    self.assertAlmostEqual(c.a.vcpu_sec_per_gib, 100.0, places=2)
    self.assertAlmostEqual(c.b.vcpu_sec_per_gib, 90.0, places=2)
    self.assertAlmostEqual(c.vcpu_per_gib_delta_pct, -10.0, places=2)
    self.assertIsNotNone(c.cost_per_gib_delta_pct)
    md = render_markdown_report('aaaa1111', 'bbbb2222', comps)
    self.assertIn('## Streaming Throughput-Normalized Metrics', md)


if __name__ == '__main__':
  unittest.main()
