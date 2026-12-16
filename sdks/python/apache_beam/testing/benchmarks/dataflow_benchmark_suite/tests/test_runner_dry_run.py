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

from dataflow_benchmark_suite import runner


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
        for entry in plan['plan']:
          self.assertTrue(entry['command_a'])
          self.assertTrue(entry['command_b'])
          self.assertNotEqual(entry['job_name_a'], entry['job_name_b'])


if __name__ == '__main__':
  unittest.main()
