#!/usr/bin/env python3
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
"""Single-command CLI for running the Dataflow Benchmark Suite against 2 commit SHAs.

Usage:
  ./scripts/run_dataflow_benchmarks.py \\
    --sha-a <baseline_sha> \\
    --sha-b <candidate_sha> \\
    --project apache-beam-testing \\
    --gcs-bucket gs://my-benchmark-bucket
"""

import os
import sys

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
BENCHMARKS_PARENT = os.path.join(
    REPO_ROOT, 'sdks', 'python', 'apache_beam', 'testing', 'benchmarks')
if BENCHMARKS_PARENT not in sys.path:
  sys.path.insert(0, BENCHMARKS_PARENT)

from dataflow_benchmark_suite.runner import main

if __name__ == '__main__':
  sys.exit(main())
