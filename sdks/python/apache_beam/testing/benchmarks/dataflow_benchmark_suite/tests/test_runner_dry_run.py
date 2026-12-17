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
"""End-to-end --dry-run tests of the single-command runner across all 102 benchmarks."""

import json
import os
import tempfile
import unittest
from unittest import mock

from dataflow_benchmark_suite import runner
from dataflow_benchmark_suite.catalog import BENCHMARKS_BY_ID
from dataflow_benchmark_suite.metrics_collector import DataflowApiClient


class RunnerDryRunTest(unittest.TestCase):

  def test_list_all_102_benchmarks(self):
    rc = runner.main([
        '--sha-a', 'HEAD',
        '--sha-b', 'HEAD',
        '--gcs-bucket', 'gs://unit-test-bucket',
        '--list',
    ])
    self.assertEqual(rc, 0)

  def test_dry_run_all_102_benchmarks(self):
    for scale, expected_pairs in (('full', 111), ('small', 103)):
      with tempfile.TemporaryDirectory() as tmpdir:
        out_dir = os.path.join(tmpdir, 'out')
        rc = runner.main([
            '--sha-a', '1111111111111111',
            '--sha-b', '2222222222222222',
            '--project', 'apache-beam-testing',
            '--gcs-bucket', 'gs://unit-test-bucket',
            '--output-dir', out_dir,
            '--provision-fixtures',
            '--scale', scale,
            '--dry-run',
        ])
        self.assertEqual(rc, 0)
        plan_path = os.path.join(out_dir, 'dry_run_plan.json')
        self.assertTrue(os.path.exists(plan_path))
        with open(plan_path, 'r', encoding='utf-8') as f:
          plan = json.load(f)
        self.assertEqual(plan['total_benchmarks'], 102)
        self.assertEqual(plan['total_job_pairs'], expected_pairs)
        ids = {entry['benchmark_id'] for entry in plan['plan']}
        self.assertEqual(len(ids), 102)
        by_id = {entry['benchmark_id']: entry for entry in plan['plan']}
        for entry in plan['plan']:
          self.assertTrue(entry['command_a'])
          self.assertTrue(entry['command_b'])
          self.assertNotEqual(entry['job_name_a'], entry['job_name_b'])

        # Issue 1: Verify A and B streaming Pub/Sub jobs use distinct subscriptions.
        s6 = by_id['S6-I1']
        cmd_a_s6 = ' '.join(s6['command_a'])
        cmd_b_s6 = ' '.join(s6['command_b'])
        self.assertIn('-a-sub', cmd_a_s6)
        self.assertIn('-b-sub', cmd_b_s6)
        self.assertNotIn('-b-sub', cmd_a_s6)
        self.assertNotIn('-a-sub', cmd_b_s6)

  def test_kafka_consumer_group_and_pubsub_isolation_per_side(self):
    from dataflow_benchmark_suite.provisioner import InfraConfig
    from dataflow_benchmark_suite.provisioner import resolve_benchmark_io_args

    infra = InfraConfig(
        project='apache-beam-testing',
        region='us-central1',
        gcs_bucket='gs://unit-test-bucket',
        kafka_bootstrap_servers='bootstrap.kafka.local:9092',
    )
    # Java Kafka benchmark (S9-I2)
    args_a = resolve_benchmark_io_args(
        BENCHMARKS_BY_ID['S9-I2'], infra, 'tag1', use_camel_case=True, scale='small', side='A')
    args_b = resolve_benchmark_io_args(
        BENCHMARKS_BY_ID['S9-I2'], infra, 'tag1', use_camel_case=True, scale='small', side='B')
    cg_a = [a for a in args_a if a.startswith('--kafkaConsumerGroup=')]
    cg_b = [a for a in args_b if a.startswith('--kafkaConsumerGroup=')]
    self.assertEqual(len(cg_a), 1)
    self.assertEqual(len(cg_b), 1)
    self.assertNotEqual(cg_a[0], cg_b[0])

    # Python Kafka benchmark (S1-I4)
    py_a = resolve_benchmark_io_args(
        BENCHMARKS_BY_ID['S1-I4'], infra, 'tag1', use_camel_case=False, scale='small', side='A')
    py_b = resolve_benchmark_io_args(
        BENCHMARKS_BY_ID['S1-I4'], infra, 'tag1', use_camel_case=False, scale='small', side='B')
    py_cg_a = [a for a in py_a if a.startswith('--kafka_consumer_group=')]
    py_cg_b = [a for a in py_b if a.startswith('--kafka_consumer_group=')]
    self.assertEqual(len(py_cg_a), 1)
    self.assertEqual(len(py_cg_b), 1)
    self.assertNotEqual(py_cg_a[0], py_cg_b[0])

  def test_streaming_soak_timer_waits_for_active_workers(self):
    spec = BENCHMARKS_BY_ID['S1-I2']
    client = DataflowApiClient(project='apache-beam-testing', region='us-central1')

    # Simulate: 3 polls with 0 active vCPUs (VM boot), then active vCPUs > 0, then drain.
    poll_count = {'n': 0}
    drained_at = {'poll': None}
    fake_now = {'t': 1000.0}

    def fake_monotonic():
      return fake_now['t']

    def fake_sleep(sec):
      fake_now['t'] += sec

    def fake_get_job(job_id):
      poll_count['n'] += 1
      if drained_at['poll'] is not None:
        return {
            'id': job_id,
            'currentState': 'JOB_STATE_DRAINED',
            'startTime': '2026-12-17T00:00:00Z',
            'currentStateTime': '2026-12-17T00:10:00Z',
        }
      return {
          'id': job_id,
          'currentState': 'JOB_STATE_RUNNING',
          'startTime': '2026-12-17T00:00:00Z',
          'currentStateTime': '2026-12-17T00:01:00Z',
      }

    def fake_get_metrics(job_id):
      # First 3 polls: workers not yet booted (CurrentVcpuCount == 0).
      if poll_count['n'] <= 3:
        return {'metrics': [{'name': {'origin': 'dataflow/v1b3', 'name': 'CurrentVcpuCount', 'context': {}}, 'scalar': 0.0}]}
      return {
          'metrics': [
              {'name': {'origin': 'dataflow/v1b3', 'name': 'CurrentVcpuCount', 'context': {}}, 'scalar': 4.0},
              {'name': {'origin': 'dataflow/v1b3', 'name': 'TotalVcpuTime', 'context': {}}, 'scalar': 400.0},
          ]
      }

    def fake_stop(job_id, drain=True):
      drained_at['poll'] = poll_count['n']
      return {}

    with mock.patch.object(client, 'get_job', side_effect=fake_get_job), \
         mock.patch.object(client, 'get_job_metrics', side_effect=fake_get_metrics), \
         mock.patch.object(client, 'stop_streaming_job', side_effect=fake_stop), \
         mock.patch.object(client, 'list_messages', return_value=[]), \
         mock.patch('dataflow_benchmark_suite.metrics_collector.time.monotonic', side_effect=fake_monotonic), \
         mock.patch('dataflow_benchmark_suite.metrics_collector.time.sleep', side_effect=fake_sleep):
      res = client.wait_and_collect(
          job_id='job-s1-test',
          spec=spec,
          sha='aaaa1111',
          repetition=1,
          poll_interval_sec=10,
          streaming_warmup_sec=10,
          streaming_soak_sec=10,
          metrics_settle_sec=0,
          timeout_sec=300,
      )

    # First 3 polls had 0 vCPUs (t=1000, 1010, 1020 -> 20s elapsed >= 20s soak,
    # MUST NOT drain yet!). Active started at poll 4 (t=1030), so drain must happen
    # only after t >= 1050 (poll >= 6).
    self.assertIsNotNone(drained_at['poll'])
    self.assertGreaterEqual(drained_at['poll'], 6)
    self.assertEqual(res.state, 'JOB_STATE_DRAINED')


if __name__ == '__main__':
  unittest.main()
