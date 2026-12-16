<!--
    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.
-->

# Dataflow Performance Benchmark Suite

Implements the full 102-benchmark Dataflow performance suite:

- **47 Batch benchmarks (`B1-I1`..`B18-I2`)** across 18 topologies (`B1`–`B18`) and 15 datasets
- **55 Streaming benchmarks (`S1-I1`..`S22-I2`)** across 22 topologies (`S1`–`S22`) and 14 datasets
- **Single-command A/B runner** (`scripts/run_dataflow_benchmarks.py`) that builds and runs all benchmarks on Cloud Dataflow against any two Apache Beam commit SHAs and compares **vCPU time**, **E2E runtime**, and **Dataflow cost**.

## Single-Command Usage

Compare two commit SHAs across all 102 benchmarks:

```bash
./scripts/run_dataflow_benchmarks.py \
  --sha-a <baseline_sha> \
  --sha-b <candidate_sha> \
  --project apache-beam-testing \
  --gcs-bucket gs://<your-benchmark-bucket>
```

Useful flags:

- `--suite all|batch|streaming` — run everything (`all`, default) or only batch/streaming
- `--benchmarks B1-I1,B2-*,S1-I1` — filter by benchmark ID or topology glob
- `--sdks java,python,python_xlang_java` — filter by SDK
- `--repetitions 3` — repetitions per benchmark per SHA (reports median + CV%)
- `--provision-fixtures --scale small|full` — materialize batch datasets and launch external streaming load generators
- `--infra-config infra.json` — point at existing Bigtable, Spanner, Managed Kafka, BigQuery, GCS, and mock RPC fixtures
- `--streaming-warmup-mins 30 --streaming-soak-mins 30` — streaming warmup + steady-state soak before drain
- `--dry-run` — validate specs and emit the complete A/B command plan to `dry_run_plan.json` without submitting jobs
- `--list` — list all matching benchmarks from the catalog

## How Two-SHA Comparison Works

1. Creates isolated temporary git worktrees at `--sha-a` and `--sha-b`.
2. Overlays the Java benchmark Gradle module (`:sdks:java:testing:dataflow-benchmark-suite`) and Python benchmark package into each worktree so even historical or feature commits without this suite can be benchmarked cleanly.
3. Builds per-SHA Beam artifacts:
   - **Java**: compiles against that SHA's Beam SDK, pushes custom Java SDK containers (`--sdkContainerImage`) for Runner v2 (including ARM64 for `c4a` benchmarks), and builds `--dataflowWorkerJar` for Runner v1 (`B7-I2`).
   - **Python**: builds that SHA's Beam Python sdist (`--sdk_location=...`) and installs it into a dedicated per-SHA virtualenv.
4. Submits SHA A and SHA B jobs side-by-side to Dataflow, waits for completion (or warmup + soak + drain for streaming), waits for committed `dataflow/v1b3` billing metrics, and computes `us-central1` Dataflow cost (Batch/Streaming vCPU, Memory, PD/SSD/Hyperdisk, Shuffle/SECU/Streaming Data, FlexRS 40% compute discount, and T4/L4/A100 GPUs).
5. Prints a side-by-side comparison table and writes `comparison_report.md`, `comparison_results.json`, and `comparison_results.csv` to `--output-dir`.

## Layout

- `scripts/run_dataflow_benchmarks.py` — single-command CLI wrapper
- `sdks/python/apache_beam/testing/benchmarks/dataflow_benchmark_suite/`
  - `catalog.py` — declarative catalog of all 102 benchmarks & 29 datasets
  - `pricing.py` — Dataflow `us-central1` billing & cost calculator
  - `metrics_collector.py` — Dataflow `v1b3` job polling & metric extractor
  - `comparator.py` — median/geomean A/B comparator & Markdown/JSON/CSV reporters
  - `sha_builder.py` — two-SHA worktree & SDK artifact builder
  - `provisioner.py` — GCP fixture config & dataset/load-generator wiring
  - `runner.py` — end-to-end A/B orchestrator
  - `pipelines/` — Python analytical (`B1`–`B10`), ML (`B12`, `B14`, `B18`), streaming (`S1`, `S2`, `S8`, `S22`), and dataset/replayer pipelines
- `sdks/java/testing/dataflow-benchmark-suite/`
  - Java batch topologies (`B1`–`B17`), streaming topologies (`S1`–`S21`), pluggable source/sink adapters, `DatasetGeneratorPipeline`, `StreamingLoadGeneratorPipeline`, and `MockRpcEnrichmentService`
