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
"""Tests verifying all 102 instantiated benchmarks, 29 datasets, and Dataflow flags."""

import unittest

from dataflow_benchmark_suite.catalog import ALL_BENCHMARKS
from dataflow_benchmark_suite.catalog import ALL_DATASETS
from dataflow_benchmark_suite.catalog import BATCH_BENCHMARKS
from dataflow_benchmark_suite.catalog import BATCH_DATASETS
from dataflow_benchmark_suite.catalog import BENCHMARKS_BY_ID
from dataflow_benchmark_suite.catalog import STREAMING_BENCHMARKS
from dataflow_benchmark_suite.catalog import STREAMING_DATASETS
from dataflow_benchmark_suite.catalog import select_benchmarks


class CatalogTest(unittest.TestCase):

  def test_exact_benchmark_and_dataset_counts(self):
    self.assertEqual(len(BATCH_BENCHMARKS), 47)
    self.assertEqual(len(STREAMING_BENCHMARKS), 55)
    self.assertEqual(len(ALL_BENCHMARKS), 102)
    self.assertEqual(len(BENCHMARKS_BY_ID), 102)
    self.assertEqual(len(BATCH_DATASETS), 15)
    self.assertEqual(len(STREAMING_DATASETS), 14)

  def test_all_topologies_covered(self):
    batch_topos = {b.topology for b in BATCH_BENCHMARKS}
    streaming_topos = {s.topology for s in STREAMING_BENCHMARKS}
    self.assertEqual(batch_topos, {f'B{i}' for i in range(1, 19)})
    self.assertEqual(streaming_topos, {f'S{i}' for i in range(1, 23)})

  def test_all_referenced_datasets_exist(self):
    for b in ALL_BENCHMARKS:
      self.assertTrue(len(b.datasets) >= 1, b.id)
      for ds in b.datasets:
        self.assertIn(ds, ALL_DATASETS, f'{b.id} references unknown dataset {ds}')

  def test_dataflow_flags_for_special_modes(self):
    # B1-I6: AutoVM default leaves workerDiskType and diskSizeGb unset, 10-job wave
    b1_i6 = BENCHMARKS_BY_ID['B1-I6']
    self.assertEqual(b1_i6.wave_count, 10)
    flags = b1_i6.build_dataflow_flags(
        project='p', region='us-central1', temp_location='gs://b/t',
        staging_location='gs://b/s', job_name='j', use_camel_case=True)
    self.assertFalse(any('DiskType' in f or 'diskSizeGb' in f for f in flags))

    # B6-I2: FlexRS
    b6_i2_flags = BENCHMARKS_BY_ID['B6-I2'].build_dataflow_flags(
        project='p', region='us-central1', temp_location='gs://b/t',
        staging_location='gs://b/s', job_name='j', use_camel_case=False)
    self.assertIn('--flexrs_goal=COST_OPTIMIZED', b6_i2_flags)

    # B7-I2: Runner v1
    b7_i2_flags = BENCHMARKS_BY_ID['B7-I2'].build_dataflow_flags(
        project='p', region='us-central1', temp_location='gs://b/t',
        staging_location='gs://b/s', job_name='j',
        dataflow_worker_jar='/tmp/worker.jar', use_camel_case=True)
    self.assertIn('--dataflowWorkerJar=/tmp/worker.jar', b7_i2_flags)
    self.assertFalse(any('use_runner_v2' in f for f in b7_i2_flags))

    # B13-I2: Worker-disk shuffle (500 GB Hyperdisk Balanced)
    b13_i2_flags = BENCHMARKS_BY_ID['B13-I2'].build_dataflow_flags(
        project='p', region='us-central1', temp_location='gs://b/t',
        staging_location='gs://b/s', job_name='j', use_camel_case=True)
    self.assertTrue(any('shuffle_mode=appliance' in f for f in b13_i2_flags))
    self.assertIn('--diskSizeGb=500', b13_i2_flags)

    # B14-I3: A100 GPU
    b14_i3_flags = BENCHMARKS_BY_ID['B14-I3'].build_dataflow_flags(
        project='p', region='us-central1', temp_location='gs://b/t',
        staging_location='gs://b/s', job_name='j', use_camel_case=False)
    self.assertTrue(any('nvidia-tesla-a100' in f for f in b14_i3_flags))

    # S1-I3: ALO + Low-cost intent
    s1_i3_flags = BENCHMARKS_BY_ID['S1-I3'].build_dataflow_flags(
        project='p', region='us-central1', temp_location='gs://b/t',
        staging_location='gs://b/s', job_name='j', use_camel_case=True)
    self.assertTrue(any('streaming_mode_at_least_once' in f for f in s1_i3_flags))
    self.assertTrue(any('streaming_engine_execution_intent=low_cost' in f for f in s1_i3_flags))

    # S3-I5: Streaming AutoVM rightfitting
    s3_i5_flags = BENCHMARKS_BY_ID['S3-I5'].build_dataflow_flags(
        project='p', region='us-central1', temp_location='gs://b/t',
        staging_location='gs://b/s', job_name='j', use_camel_case=True)
    self.assertTrue(any('enable_streaming_rightfitting' in f for f in s3_i5_flags))
    self.assertTrue(any('auto_vm_selection_machine_families=n4|n4d|c4|c4d' in f for f in s3_i5_flags))

  def test_select_benchmarks_filters(self):
    self.assertEqual(len(select_benchmarks(suite='batch')), 47)
    self.assertEqual(len(select_benchmarks(suite='streaming')), 55)
    self.assertEqual(len(select_benchmarks(patterns=['B1-*'])), 6)
    self.assertEqual(len(select_benchmarks(patterns=['S22-*'])), 2)
    self.assertEqual(
        {b.id for b in select_benchmarks(patterns=['B1-I1', 'S1-I1'])},
        {'B1-I1', 'S1-I1'})


if __name__ == '__main__':
  unittest.main()
