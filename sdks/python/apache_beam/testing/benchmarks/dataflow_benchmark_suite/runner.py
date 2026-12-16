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
"""Single-command A/B Dataflow benchmark orchestrator comparing two commit SHAs."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import as_completed
from datetime import datetime
from datetime import timezone
import json
import logging
import os
import re
import subprocess
import sys
import tempfile
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Sequence
from typing import Tuple

from .catalog import ALL_BENCHMARKS
from .catalog import BenchmarkSpec
from .catalog import RunnerMode
from .catalog import SdkKind
from .catalog import SuiteKind
from .catalog import select_benchmarks
from .comparator import compare_runs
from .comparator import render_terminal_table
from .comparator import write_comparison_artifacts
from .metrics_collector import DataflowApiClient
from .metrics_collector import JobRunMetrics
from .provisioner import InfraConfig
from .provisioner import ensure_core_gcp_fixtures
from .provisioner import required_datasets
from .provisioner import resolve_benchmark_io_args
from .sha_builder import BuiltShaArtifacts
from .sha_builder import build_artifacts_for_sha
from .sha_builder import cleanup_worktree

LOG = logging.getLogger(__name__)
JOB_ID_RE = re.compile(r'SUBMITTED_JOB_ID=([A-Za-z0-9_\-]+)')

JAVA_BATCH_MAIN = 'org.apache.beam.sdk.testing.benchmarks.dataflow.batch.BatchBenchmarkLauncher'
JAVA_STREAMING_MAIN = 'org.apache.beam.sdk.testing.benchmarks.dataflow.streaming.StreamingBenchmarkLauncher'
JAVA_DATASET_GEN_MAIN = 'org.apache.beam.sdk.testing.benchmarks.dataflow.DatasetGeneratorPipeline'
JAVA_LOADGEN_MAIN = 'org.apache.beam.sdk.testing.benchmarks.dataflow.StreamingLoadGeneratorPipeline'


def find_repo_root() -> str:
  cur = os.path.abspath(os.path.dirname(__file__))
  while cur != os.path.dirname(cur):
    if os.path.exists(os.path.join(cur, 'settings.gradle.kts')):
      return cur
    cur = os.path.dirname(cur)
  return os.getcwd()


def _python_module_for_spec(spec: BenchmarkSpec) -> str:
  base = 'apache_beam.testing.benchmarks.dataflow_benchmark_suite.pipelines'
  if spec.suite == SuiteKind.STREAMING:
    return f'{base}.streaming_pipelines'
  if spec.topology in ('B12', 'B14', 'B18'):
    return f'{base}.batch_ml'
  return f'{base}.batch_analytical'


def build_launch_command(
    *,
    spec: BenchmarkSpec,
    artifacts: BuiltShaArtifacts,
    infra: InfraConfig,
    run_tag: str,
    repetition: int,
    wave_idx: int = 0,
) -> Tuple[List[str], str]:
  """Constructs the exact subprocess command + job_name to launch one benchmark on Dataflow."""
  suffix = f'w{wave_idx}' if spec.wave_count > 1 else ''
  job_name = (
      f"dfbench-{spec.id.lower()}-{artifacts.short_sha[:8]}-r{repetition}{suffix}-{run_tag}"
  ).replace('_', '-')[:63].rstrip('-')

  bucket = infra.gcs_bucket.rstrip('/')
  temp_loc = f'{bucket}/temp/{job_name}'
  staging_loc = f'{bucket}/staging/{job_name}'

  if spec.sdk == SdkKind.JAVA:
    container_img = (
        artifacts.java_arm64_container_image
        if spec.worker_pool.is_arm64
        else artifacts.java_container_image)
    if spec.runner_mode == RunnerMode.RUNNER_V1:
      container_img = None
    df_flags = spec.build_dataflow_flags(
        project=infra.project,
        region=infra.region,
        temp_location=temp_loc,
        staging_location=staging_loc,
        job_name=job_name,
        sdk_container_image=container_img,
        dataflow_worker_jar=artifacts.java_worker_jar,
        use_camel_case=True,
    )
    io_args = resolve_benchmark_io_args(
        spec, infra, f'{run_tag}_r{repetition}{suffix}', use_camel_case=True)
    all_args = df_flags + io_args + ['--asyncSubmit=true']
    main_cls = (
        JAVA_STREAMING_MAIN if spec.suite == SuiteKind.STREAMING else JAVA_BATCH_MAIN)
    cmd = [
        os.path.join(artifacts.worktree_dir, 'gradlew'),
        '--no-daemon',
        ':sdks:java:testing:dataflow-benchmark-suite:runBenchmark',
        f'-Pbenchmark.mainClass={main_cls}',
        f"-Pbenchmark.args={' '.join(all_args)}",
    ]
    return cmd, job_name

  # Python or Python xlang Java
  df_flags = spec.build_dataflow_flags(
      project=infra.project,
      region=infra.region,
      temp_location=temp_loc,
      staging_location=staging_loc,
      job_name=job_name,
      sdk_container_image=artifacts.python_container_image,
      sdk_location=artifacts.python_sdist_path,
      use_camel_case=False,
  )
  io_args = resolve_benchmark_io_args(
      spec, infra, f'{run_tag}_r{repetition}{suffix}', use_camel_case=False)
  py_bin = artifacts.python_venv_bin or sys.executable
  mod = _python_module_for_spec(spec)
  cmd = [py_bin, '-m', mod] + io_args + df_flags + ['--async_submit']
  return cmd, job_name


def submit_job(
    cmd: Sequence[str],
    *,
    cwd: str,
    env: Optional[Dict[str, str]] = None,
) -> str:
  """Executes a pipeline launcher command and extracts SUBMITTED_JOB_ID."""
  LOG.info('Submitting pipeline: %s', ' '.join(cmd[:6]))
  proc = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True)
  combined = (proc.stdout or '') + '\n' + (proc.stderr or '')
  if proc.returncode != 0:
    raise RuntimeError(
        f'Pipeline submission failed (exit {proc.returncode}):\n{combined[-4000:]}')
  match = JOB_ID_RE.search(combined)
  if not match:
    raise RuntimeError(
        f'Could not find SUBMITTED_JOB_ID in launcher output:\n{combined[-4000:]}')
  return match.group(1)


def _provision_datasets_if_requested(
    *,
    specs: Sequence[BenchmarkSpec],
    artifacts: BuiltShaArtifacts,
    infra: InfraConfig,
    scale: str,
    run_tag: str,
    env: Dict[str, str],
    dry_run: bool,
) -> List[str]:
  """Materializes required batch datasets and starts streaming load generators if requested."""
  ensure_core_gcp_fixtures(infra, specs, dry_run=dry_run)
  needed = required_datasets(specs)
  loadgen_job_ids: List[str] = []

  py_batch_datasets = {
      'kaggle_criteo_scaled',
      'synthetic_media_dicom_blobs',
      'imagenet_1m_jpegs',
      'sentences_2m_nlp',
  }

  for ds_id in needed['batch']:
    if ds_id in py_batch_datasets:
      py_bin = artifacts.python_venv_bin or sys.executable
      cmd = [
          py_bin, '-m',
          'apache_beam.testing.benchmarks.dataflow_benchmark_suite.pipelines.dataset_generators',
          f'--dataset_id={ds_id}',
          f'--dataset_base_uri={infra.dataset_base_uri}',
          f'--bq_dataset={infra.project}:{infra.bq_dataset}',
          f'--scale={scale}',
          '--runner=DataflowRunner',
          f'--project={infra.project}',
          f'--region={infra.region}',
          f'--temp_location={infra.gcs_bucket.rstrip("/")}/temp/gen-{ds_id}',
          f'--staging_location={infra.gcs_bucket.rstrip("/")}/staging/gen-{ds_id}',
      ]
    else:
      gen_args = ' '.join([
          '--runner=DataflowRunner',
          f'--project={infra.project}',
          f'--region={infra.region}',
          f'--tempLocation={infra.gcs_bucket.rstrip("/")}/temp/gen-{ds_id}',
          f'--stagingLocation={infra.gcs_bucket.rstrip("/")}/staging/gen-{ds_id}',
          f'--datasetId={ds_id}',
          f'--datasetBaseUri={infra.dataset_base_uri}',
          f'--bigQueryDataset={infra.project}:{infra.bq_dataset}',
          f'--icebergWarehouse={infra.iceberg_warehouse}',
          f'--scale={scale}',
      ])
      cmd = [
          os.path.join(artifacts.worktree_dir, 'gradlew'),
          '--no-daemon',
          ':sdks:java:testing:dataflow-benchmark-suite:runBenchmark',
          f'-Pbenchmark.mainClass={JAVA_DATASET_GEN_MAIN}',
          f'-Pbenchmark.args={gen_args}',
      ]
    if dry_run:
      LOG.info('[dry-run] Materialize batch dataset %s: %s', ds_id, ' '.join(cmd))
    else:
      subprocess.check_call(cmd, cwd=artifacts.worktree_dir, env=env)

  for ds_id in needed['streaming']:
    if ds_id == 'periodic_reference_lookup':
      continue
    if ds_id in ('replayed_sentences_50k', 'replayed_imagenet_50k_uris'):
      py_bin = artifacts.python_venv_bin or sys.executable
      topic = infra.pubsub_topic(f'in-{ds_id.replace("_", "-")}')
      cmd = [
          py_bin, '-m',
          'apache_beam.testing.benchmarks.dataflow_benchmark_suite.pipelines.dataset_generators',
          f'--dataset_id={ds_id}',
          f'--pubsub_output_topic={topic}',
          f'--scale={scale}',
          '--runner=DataflowRunner',
          f'--project={infra.project}',
          f'--region={infra.region}',
          f'--temp_location={infra.gcs_bucket.rstrip("/")}/temp/lg-{ds_id}',
          f'--staging_location={infra.gcs_bucket.rstrip("/")}/staging/lg-{ds_id}',
          '--async_submit',
      ]
    else:
      transport = 'pubsub'
      if ds_id == 'gcs_microbatch_file_stream':
        transport = 'gcs_files'
      elif ds_id == 'spanner_cdc_mutation_stream':
        transport = 'spanner_cdc'
      rate = 1000 if scale != 'full' else 110000
      lg_args = ' '.join([
          '--runner=DataflowRunner',
          '--streaming=true',
          f'--project={infra.project}',
          f'--region={infra.region}',
          f'--tempLocation={infra.gcs_bucket.rstrip("/")}/temp/lg-{ds_id}',
          f'--stagingLocation={infra.gcs_bucket.rstrip("/")}/staging/lg-{ds_id}',
          f'--jobName=dfbench-lg-{ds_id.replace("_", "-")[:25]}-{run_tag}',
          f'--transport={transport}',
          f'--ratePerSec={rate}',
          f'--pubsubOutputTopic={infra.pubsub_topic(f"in-{ds_id.replace(chr(95), chr(45))}")}',
          f'--outputUri={infra.dataset_base_uri.rstrip("/")}/streaming_microbatch',
          f'--spannerInstanceId={infra.spanner_instance}',
          f'--spannerDatabaseId={infra.spanner_database}',
          f'--spannerTable={infra.spanner_table}',
          '--asyncSubmit=true',
      ])
      cmd = [
          os.path.join(artifacts.worktree_dir, 'gradlew'),
          '--no-daemon',
          ':sdks:java:testing:dataflow-benchmark-suite:runBenchmark',
          f'-Pbenchmark.mainClass={JAVA_LOADGEN_MAIN}',
          f'-Pbenchmark.args={lg_args}',
      ]
    if dry_run:
      LOG.info('[dry-run] Launch streaming load generator %s: %s', ds_id, ' '.join(cmd))
    else:
      job_id = submit_job(cmd, cwd=artifacts.worktree_dir, env=env)
      loadgen_job_ids.append(job_id)

  return loadgen_job_ids


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
  parser = argparse.ArgumentParser(
      description=(
          'Run the Dataflow performance benchmark suite (47 Batch B1-B18 + '
          '55 Streaming S1-S22 = 102 benchmarks) on Dataflow against 2 commit '
          'SHAs and compare vCPU time, E2E runtime, and Dataflow cost.'))
  parser.add_argument('--sha-a', required=True, help='Baseline git commit SHA or ref.')
  parser.add_argument('--sha-b', required=True, help='Candidate git commit SHA or ref.')
  parser.add_argument(
      '--project',
      default='apache-beam-testing',
      help='GCP project ID for Dataflow execution (default: apache-beam-testing).')
  parser.add_argument(
      '--region', default='us-central1', help='GCP region (default: us-central1).')
  parser.add_argument(
      '--gcs-bucket',
      required=True,
      help='GCS bucket (gs://...) for temp, staging, datasets, and outputs.')
  parser.add_argument(
      '--docker-repo',
      default='',
      help='Artifact Registry / GCR repo root for Java SDK containers (default: gcr.io/<project>/dfbench).')
  parser.add_argument(
      '--suite',
      choices=['all', 'batch', 'streaming'],
      default='all',
      help='Which suite to execute (default: all = 102 benchmarks).')
  parser.add_argument(
      '--benchmarks',
      default='',
      help='Comma-separated benchmark IDs or globs (e.g. B1-I1,B2-*,S1-I1). Default: all.')
  parser.add_argument(
      '--sdks',
      default='',
      help='Optional comma-separated SDK filter (java,python,python_xlang_java).')
  parser.add_argument(
      '--scale',
      choices=['smoke', 'small', 'full'],
      default='full',
      help='Dataset scale when provisioning fixtures (default: full).')
  parser.add_argument(
      '--repetitions',
      type=int,
      default=1,
      help='Repetitions per benchmark per SHA (doc recommends 3 for primary gates; default: 1).')
  parser.add_argument(
      '--streaming-warmup-mins',
      type=int,
      default=30,
      help='Streaming warmup window in minutes before soak (default: 30).')
  parser.add_argument(
      '--streaming-soak-mins',
      type=int,
      default=30,
      help='Streaming steady-state soak window in minutes before drain (default: 30).')
  parser.add_argument(
      '--metrics-settle-sec',
      type=int,
      default=120,
      help='Seconds to wait after job completion for Dataflow billing metrics (default: 120).')
  parser.add_argument(
      '--max-parallel-jobs',
      type=int,
      default=4,
      help='Maximum concurrent benchmark jobs submitted in parallel (default: 4).')
  parser.add_argument(
      '--infra-config',
      default='',
      help='Optional JSON file specifying Bigtable, Spanner, Kafka, BQ, and GCS fixture URIs.')
  parser.add_argument(
      '--provision-fixtures',
      action='store_true',
      help='Materialize required datasets and start external streaming load generators before running.')
  parser.add_argument(
      '--java-home',
      default=os.environ.get('JAVA_HOME', ''),
      help='Optional JAVA_HOME override for Gradle builds (Java 17 or 21 recommended).')
  parser.add_argument(
      '--python-bin',
      default=sys.executable,
      help='Python interpreter for creating per-SHA virtualenvs.')
  parser.add_argument('--java-container-a', default='', help='Pre-built Java SDK container for SHA A.')
  parser.add_argument('--java-container-b', default='', help='Pre-built Java SDK container for SHA B.')
  parser.add_argument('--java-arm64-container-a', default='', help='Pre-built ARM64 Java container for SHA A.')
  parser.add_argument('--java-arm64-container-b', default='', help='Pre-built ARM64 Java container for SHA B.')
  parser.add_argument('--python-container-a', default='', help='Optional custom Python container for SHA A.')
  parser.add_argument('--python-container-b', default='', help='Optional custom Python container for SHA B.')
  parser.add_argument(
      '--skip-container-build',
      action='store_true',
      help='Skip building/pushing Java Docker images (use with pre-built images).')
  parser.add_argument(
      '--work-dir',
      default='',
      help='Scratch directory for temporary git worktrees and venvs.')
  parser.add_argument(
      '--keep-worktrees',
      action='store_true',
      help='Do not delete temporary git worktrees on exit.')
  parser.add_argument(
      '--output-dir',
      default='./dataflow_benchmark_results',
      help='Directory where comparison_report.md, JSON, and CSV will be saved.')
  parser.add_argument(
      '--list',
      action='store_true',
      help='List matching benchmarks from the catalog and exit.')
  parser.add_argument(
      '--dry-run',
      action='store_true',
      help='Validate specs, generate all SHA A & SHA B launch commands, and write dry-run plan without calling GCP.')
  return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
  logging.basicConfig(
      level=logging.INFO,
      format='%(asctime)s [%(levelname)s] %(name)s: %(message)s')
  args = parse_args(argv)

  patterns = [p.strip() for p in args.benchmarks.split(',') if p.strip()] or None
  sdks = [s.strip() for s in args.sdks.split(',') if s.strip()] or None
  specs = select_benchmarks(suite=args.suite, patterns=patterns, sdks=sdks)

  if not specs:
    LOG.error('No benchmarks matched filters (suite=%s, benchmarks=%s, sdks=%s).',
              args.suite, args.benchmarks, args.sdks)
    return 2

  if args.list:
    print(f'Matched {len(specs)} / {len(ALL_BENCHMARKS)} benchmarks:')
    for s in specs:
      print(f'  {s.id:<8} [{s.suite.value:<9}] [{s.sdk.value:<17}] {s.topology_name}')
    return 0

  repo_root = find_repo_root()
  run_tag = datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')
  docker_repo = args.docker_repo or f'gcr.io/{args.project}/dfbench'

  if args.infra_config:
    infra = InfraConfig.from_file(
        args.infra_config, project=args.project, region=args.region, gcs_bucket=args.gcs_bucket)
  else:
    infra = InfraConfig(project=args.project, region=args.region, gcs_bucket=args.gcs_bucket)

  work_dir = args.work_dir or tempfile.mkdtemp(prefix='beam-dfbench-')
  os.makedirs(args.output_dir, exist_ok=True)

  LOG.info(
      'Selected %d benchmarks (%d batch, %d streaming) comparing %s vs %s',
      len(specs),
      sum(1 for s in specs if s.suite == SuiteKind.BATCH),
      sum(1 for s in specs if s.suite == SuiteKind.STREAMING),
      args.sha_a,
      args.sha_b)

  artifacts_a: Optional[BuiltShaArtifacts] = None
  artifacts_b: Optional[BuiltShaArtifacts] = None
  loadgen_jobs: List[str] = []
  df_client = DataflowApiClient(project=infra.project, region=infra.region)

  env = os.environ.copy()
  if args.java_home:
    env['JAVA_HOME'] = args.java_home
    env['PATH'] = os.path.join(args.java_home, 'bin') + os.pathsep + env.get('PATH', '')

  try:
    artifacts_a = build_artifacts_for_sha(
        harness_repo_root=repo_root,
        sha=args.sha_a,
        work_dir=work_dir,
        specs=specs,
        docker_repo_root=docker_repo,
        java_home=args.java_home or None,
        python_executable=args.python_bin,
        java_container_override=args.java_container_a or None,
        java_arm64_container_override=args.java_arm64_container_a or None,
        python_container_override=args.python_container_a or None,
        skip_container_build=args.skip_container_build,
        dry_run=args.dry_run,
    )
    artifacts_b = build_artifacts_for_sha(
        harness_repo_root=repo_root,
        sha=args.sha_b,
        work_dir=work_dir,
        specs=specs,
        docker_repo_root=docker_repo,
        java_home=args.java_home or None,
        python_executable=args.python_bin,
        java_container_override=args.java_container_b or None,
        java_arm64_container_override=args.java_arm64_container_b or None,
        python_container_override=args.python_container_b or None,
        skip_container_build=args.skip_container_build,
        dry_run=args.dry_run,
    )

    if args.provision_fixtures:
      loadgen_jobs = _provision_datasets_if_requested(
          specs=specs,
          artifacts=artifacts_a,
          infra=infra,
          scale=args.scale,
          run_tag=run_tag,
          env=env,
          dry_run=args.dry_run,
      )

    if args.dry_run:
      plan: List[Dict[str, Any]] = []
      for spec in specs:
        for rep in range(1, args.repetitions + 1):
          for w in range(spec.wave_count):
            cmd_a, name_a = build_launch_command(
                spec=spec, artifacts=artifacts_a, infra=infra, run_tag=run_tag, repetition=rep, wave_idx=w)
            cmd_b, name_b = build_launch_command(
                spec=spec, artifacts=artifacts_b, infra=infra, run_tag=run_tag, repetition=rep, wave_idx=w)
            plan.append({
                'benchmark_id': spec.id,
                'suite': spec.suite.value,
                'sdk': spec.sdk.value,
                'repetition': rep,
                'wave_idx': w,
                'job_name_a': name_a,
                'job_name_b': name_b,
                'command_a': cmd_a,
                'command_b': cmd_b,
            })
      plan_path = os.path.join(args.output_dir, 'dry_run_plan.json')
      with open(plan_path, 'w', encoding='utf-8') as f:
        json.dump(
            {
                'sha_a': artifacts_a.sha,
                'sha_b': artifacts_b.sha,
                'total_benchmarks': len(specs),
                'total_job_pairs': len(plan),
                'plan': plan,
            },
            f,
            indent=2)
      print(
          f'[DRY RUN] Validated {len(specs)} benchmarks ({len(plan)} A/B job pairs). '
          f'Full execution plan written to: {plan_path}')
      return 0

    # Live execution: interleave SHA A and SHA B side-by-side per benchmark to cancel temporal drift
    runs_a: List[JobRunMetrics] = []
    runs_b: List[JobRunMetrics] = []

    def _run_one_job(
        spec: BenchmarkSpec,
        artifacts: BuiltShaArtifacts,
        rep: int,
        wave_idx: int,
    ) -> JobRunMetrics:
      cmd, _ = build_launch_command(
          spec=spec,
          artifacts=artifacts,
          infra=infra,
          run_tag=run_tag,
          repetition=rep,
          wave_idx=wave_idx)
      job_id = submit_job(cmd, cwd=artifacts.worktree_dir, env=env)
      return df_client.wait_and_collect(
          spec=spec,
          sha=artifacts.sha,
          repetition=rep,
          job_id=job_id,
          streaming_warmup_sec=args.streaming_warmup_mins * 60,
          streaming_soak_sec=args.streaming_soak_mins * 60,
          metrics_settle_sec=args.metrics_settle_sec,
      )

    tasks: List[Tuple[str, BenchmarkSpec, BuiltShaArtifacts, int, int]] = []
    for spec in specs:
      for rep in range(1, args.repetitions + 1):
        for w in range(spec.wave_count):
          tasks.append(('A', spec, artifacts_a, rep, w))
          tasks.append(('B', spec, artifacts_b, rep, w))

    with ThreadPoolExecutor(max_workers=max(1, args.max_parallel_jobs)) as pool:
      future_to_side = {
          pool.submit(_run_one_job, spec, art, rep, w): (side, spec.id)
          for side, spec, art, rep, w in tasks
      }
      for fut in as_completed(future_to_side):
        side, bid = future_to_side[fut]
        metrics = fut.result()
        if side == 'A':
          runs_a.append(metrics)
        else:
          runs_b.append(metrics)
        LOG.info(
            'Completed [%s %s]: job=%s vCPU=%.1fs E2E=%.1fs Cost=$%.4f (%s)',
            bid, side, metrics.job_id, metrics.vcpu_time_sec,
            metrics.e2e_runtime_sec, metrics.dataflow_cost_usd, metrics.console_url)

    comparisons = compare_runs(artifacts_a.sha, artifacts_b.sha, runs_a, runs_b)
    print()
    print(render_terminal_table(artifacts_a.sha, artifacts_b.sha, comparisons))
    written = write_comparison_artifacts(
        args.output_dir, artifacts_a.sha, artifacts_b.sha, comparisons, runs_a, runs_b)
    print(f"\nReports written: {written['markdown']}, {written['json']}, {written['csv']}")
    return 0
  finally:
    for lg_job_id in loadgen_jobs:
      try:
        df_client.stop_streaming_job(lg_job_id, drain=False)
      except Exception as exc:
        LOG.warning('Failed to stop load generator job %s: %s', lg_job_id, exc)
    if not args.keep_worktrees and not args.dry_run:
      if artifacts_a is not None:
        cleanup_worktree(repo_root, artifacts_a)
      if artifacts_b is not None:
        cleanup_worktree(repo_root, artifacts_b)


if __name__ == '__main__':
  sys.exit(main())
