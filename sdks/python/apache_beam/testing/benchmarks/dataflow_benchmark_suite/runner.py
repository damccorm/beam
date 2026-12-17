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
import math
import os
import re
import statistics
import subprocess
import sys
import tempfile
import threading
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Sequence
from typing import Tuple

from .catalog import ALL_BENCHMARKS
from .catalog import BenchmarkSpec
from .catalog import ConnectorKind
from .catalog import RunnerMode
from .catalog import SchedulingMode
from .catalog import SdkKind
from .catalog import SuiteKind
from .catalog import select_benchmarks
from .comparator import compare_runs
from .comparator import render_terminal_table
from .comparator import write_comparison_artifacts
from .dashboard import start_dashboard_background
from .metrics_collector import DataflowApiClient
from .metrics_collector import JobRunMetrics
from .pricing import CostBreakdown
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


def _utc_now() -> str:
  return datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')


def _geomean_delta(pairs: Sequence[Tuple[float, float]]) -> Optional[float]:
  ratios = [b / a for a, b in pairs if a > 0.0 and b > 0.0]
  if not ratios:
    return None
  return (math.exp(sum(math.log(r) for r in ratios) / len(ratios)) - 1.0) * 100.0


def _pct_delta(a: Optional[float], b: Optional[float]) -> Optional[float]:
  if a is None or b is None or a <= 0.0:
    return None
  return ((b - a) / a) * 100.0


def _metrics_from_dict(d: Dict[str, Any]) -> JobRunMetrics:
  cb_raw = d.get('cost_breakdown') or {}
  cb = CostBreakdown(
      vcpu_cost_usd=float(cb_raw.get('vcpu_cost_usd', 0.0)),
      memory_cost_usd=float(cb_raw.get('memory_cost_usd', 0.0)),
      disk_cost_usd=float(cb_raw.get('disk_cost_usd', 0.0)),
      shuffle_or_streaming_cost_usd=float(cb_raw.get('shuffle_or_streaming_cost_usd', 0.0)),
      gpu_cost_usd=float(cb_raw.get('gpu_cost_usd', 0.0)),
  )
  return JobRunMetrics(
      benchmark_id=d['benchmark_id'],
      sha=d['sha'],
      repetition=int(d.get('repetition', 1)),
      job_id=d.get('job_id', ''),
      project=d.get('project', ''),
      region=d.get('region', ''),
      state=d.get('state', 'JOB_STATE_UNKNOWN'),
      console_url=d.get('console_url', ''),
      e2e_runtime_sec=float(d.get('e2e_runtime_sec', 0.0)),
      active_worker_runtime_sec=d.get('active_worker_runtime_sec'),
      boot_teardown_sec=d.get('boot_teardown_sec'),
      vcpu_time_sec=float(d.get('vcpu_time_sec', 0.0)),
      memory_gib_hr=float(d.get('memory_gib_hr', 0.0)),
      shuffle_gib=float(d.get('shuffle_gib', 0.0)),
      streaming_gib=float(d.get('streaming_gib', 0.0)),
      secu_hr=float(d.get('secu_hr', 0.0)),
      gpu_hr=float(d.get('gpu_hr', 0.0)),
      cost_breakdown=cb,
      raw_system_metrics=d.get('raw_system_metrics') or {},
  )


class LiveStateStore:
  """Thread-safe atomic state file powering the live local benchmark dashboard."""

  def __init__(
      self,
      path: str,
      *,
      specs: Sequence[BenchmarkSpec],
      meta: Dict[str, Any],
      resume: bool = False,
  ):
    self.path = path
    self._lock = threading.Lock()
    self._state: Dict[str, Any] = {
        'phase': 'INITIALIZING',
        'batch_status': '',
        'updated_at': _utc_now(),
        'meta': dict(meta),
        'benchmarks': {},
        'summary': {},
        'events': [],
        'runs_a': [],
        'runs_b': [],
    }
    if resume and os.path.exists(path):
      try:
        with open(path, 'r', encoding='utf-8') as f:
          prior = json.load(f)
        self._state['benchmarks'] = prior.get('benchmarks', {})
        self._state['events'] = prior.get('events', [])[-200:]
        self._state['runs_a'] = prior.get('runs_a', [])
        self._state['runs_b'] = prior.get('runs_b', [])
      except Exception as exc:
        LOG.warning('Could not resume state from %s: %s', path, exc)

    for idx, s in enumerate(specs):
      if s.id not in self._state['benchmarks']:
        conns = (
            ','.join(c.value for c in s.sources)
            + ' -> '
            + ','.join(c.value for c in s.sinks)
        )
        self._state['benchmarks'][s.id] = {
            'order': idx,
            'id': s.id,
            'suite': s.suite.value,
            'sdk': s.sdk.value,
            'topology': s.topology,
            'topology_name': s.topology_name,
            'connectors': conns,
            'status': 'QUEUED',
            'state_a': None,
            'state_b': None,
            'job_id_a': None,
            'job_id_b': None,
            'console_url_a': None,
            'console_url_b': None,
            'vcpu_sec_a': None,
            'vcpu_sec_b': None,
            'vcpu_delta_pct': None,
            'e2e_sec_a': None,
            'e2e_sec_b': None,
            'e2e_delta_pct': None,
            'cost_usd_a': None,
            'cost_usd_b': None,
            'cost_delta_pct': None,
            'error': None,
        }
      elif 'order' not in self._state['benchmarks'][s.id]:
        self._state['benchmarks'][s.id]['order'] = idx

    self._recompute_summary_locked()
    self._flush_locked()

  def is_completed(self, bid: str) -> bool:
    with self._lock:
      entry = self._state['benchmarks'].get(bid, {})
      return entry.get('status') == 'DONE'

  def get_saved_runs(self) -> Tuple[List[JobRunMetrics], List[JobRunMetrics]]:
    with self._lock:
      ra = [_metrics_from_dict(x) for x in self._state.get('runs_a', [])]
      rb = [_metrics_from_dict(x) for x in self._state.get('runs_b', [])]
      return ra, rb

  def update_meta(self, updates: Dict[str, Any]) -> None:
    with self._lock:
      self._state['meta'].update(updates)
      self._flush_locked()

  def set_phase(self, phase: str, batch_status: Optional[str] = None) -> None:
    with self._lock:
      self._state['phase'] = phase
      if batch_status is not None:
        self._state['batch_status'] = batch_status
      self._log_locked(f'Phase: {phase}' + (f' ({batch_status})' if batch_status else ''))
      self._flush_locked()

  def log_event(self, msg: str) -> None:
    with self._lock:
      self._log_locked(msg)
      self._flush_locked()

  def record_submitting(self, bid: str, side: str) -> None:
    with self._lock:
      b = self._state['benchmarks'][bid]
      b[f'state_{side.lower()}'] = 'SUBMITTING'
      if b['status'] in ('QUEUED', 'FAILED', 'PARTIAL'):
        b['status'] = 'SUBMITTING'
      b['error'] = None
      self._log_locked(f'[{bid} {side}] Submitting Dataflow job...')
      self._flush_locked()

  def record_running(self, bid: str, side: str, job_id: str, console_url: str) -> None:
    with self._lock:
      b = self._state['benchmarks'][bid]
      sl = side.lower()
      b[f'job_id_{sl}'] = job_id
      b[f'console_url_{sl}'] = console_url
      b[f'state_{sl}'] = 'RUNNING'
      b['status'] = 'RUNNING'
      self._log_locked(f'[{bid} {side}] Running job {job_id}')
      self._flush_locked()

  def record_result(self, bid: str, side: str, metrics: JobRunMetrics) -> None:
    with self._lock:
      sl = side.lower()
      runs_key = f'runs_{sl}'
      self._state[runs_key].append(metrics.to_dict())

      b = self._state['benchmarks'][bid]
      b[f'job_id_{sl}'] = metrics.job_id
      b[f'console_url_{sl}'] = metrics.console_url
      ok_states = {'JOB_STATE_DONE', 'JOB_STATE_DRAINED', 'JOB_STATE_CANCELLED'}
      is_ok = metrics.state in ok_states
      b[f'state_{sl}'] = 'DONE' if is_ok else metrics.state

      # Aggregate all succeeded runs for this (bid, side)
      side_runs = [
          r for r in self._state[runs_key]
          if r['benchmark_id'] == bid and r['state'] in ok_states
      ]
      if side_runs:
        b[f'vcpu_sec_{sl}'] = round(statistics.median(r['vcpu_time_sec'] for r in side_runs), 2)
        b[f'e2e_sec_{sl}'] = round(statistics.median(r['e2e_runtime_sec'] for r in side_runs), 2)
        b[f'cost_usd_{sl}'] = round(statistics.median(r['dataflow_cost_usd'] for r in side_runs), 6)

      b['vcpu_delta_pct'] = _pct_delta(b['vcpu_sec_a'], b['vcpu_sec_b'])
      b['e2e_delta_pct'] = _pct_delta(b['e2e_sec_a'], b['e2e_sec_b'])
      b['cost_delta_pct'] = _pct_delta(b['cost_usd_a'], b['cost_usd_b'])

      sa, sb = b['state_a'], b['state_b']
      if sa == 'DONE' and sb == 'DONE':
        b['status'] = 'DONE'
      elif sa in ('RUNNING', 'SUBMITTING') or sb in ('RUNNING', 'SUBMITTING'):
        b['status'] = 'RUNNING'
      elif sa == 'DONE' or sb == 'DONE':
        b['status'] = 'PARTIAL' if (sa is not None and sb is not None) else 'RUNNING'
      else:
        b['status'] = 'FAILED'

      if not is_ok:
        err = f'{side}: terminal state {metrics.state}'
        b['error'] = f"{b['error']}; {err}" if b.get('error') else err

      self._log_locked(
          f'[{bid} {side}] Finished ({metrics.state}) vCPU={metrics.vcpu_time_sec:.1f}s '
          f'E2E={metrics.e2e_runtime_sec:.1f}s Cost=${metrics.dataflow_cost_usd:.4f}')
      self._recompute_summary_locked()
      self._flush_locked()

  def record_error(self, bid: str, side: str, error_msg: str) -> None:
    with self._lock:
      sl = side.lower()
      b = self._state['benchmarks'][bid]
      b[f'state_{sl}'] = 'FAILED'
      non_empty = [
          ln.strip() for ln in error_msg.strip().splitlines()
          if ln.strip() and ln.strip() not in (']', '}', ')', '>')
      ]
      summary_line = non_empty[-1] if non_empty else error_msg.strip()
      short_err = f'{side}: {summary_line[:240]}'
      b['error'] = f"{b['error']} | {short_err}" if b.get('error') else short_err
      sa, sb = b['state_a'], b['state_b']
      if sa in ('RUNNING', 'SUBMITTING') or sb in ('RUNNING', 'SUBMITTING'):
        b['status'] = 'RUNNING'
      elif sa == 'DONE' or sb == 'DONE':
        b['status'] = 'PARTIAL'
      else:
        b['status'] = 'FAILED'
      self._log_locked(f'[{bid} {side}] ERROR: {short_err}')
      self._recompute_summary_locked()
      self._flush_locked()

  def _log_locked(self, msg: str) -> None:
    self._state['events'].append({'ts': _utc_now(), 'msg': msg})
    if len(self._state['events']) > 300:
      self._state['events'] = self._state['events'][-300:]

  def _recompute_summary_locked(self) -> None:
    done = [b for b in self._state['benchmarks'].values() if b['status'] == 'DONE']
    vcpu_pairs = [
        (b['vcpu_sec_a'], b['vcpu_sec_b'])
        for b in done if b['vcpu_sec_a'] and b['vcpu_sec_b']
    ]
    e2e_pairs = [
        (b['e2e_sec_a'], b['e2e_sec_b'])
        for b in done if b['e2e_sec_a'] and b['e2e_sec_b']
    ]
    cost_pairs = [
        (b['cost_usd_a'], b['cost_usd_b'])
        for b in done if b['cost_usd_a'] and b['cost_usd_b']
    ]
    self._state['summary'] = {
        'paired_count': len(done),
        'geomean_vcpu_delta_pct': _geomean_delta(vcpu_pairs),
        'geomean_e2e_delta_pct': _geomean_delta(e2e_pairs),
        'geomean_cost_delta_pct': _geomean_delta(cost_pairs),
        'total_vcpu_sec_a': sum(b['vcpu_sec_a'] or 0.0 for b in done),
        'total_vcpu_sec_b': sum(b['vcpu_sec_b'] or 0.0 for b in done),
        'total_cost_a': sum(b['cost_usd_a'] or 0.0 for b in done),
        'total_cost_b': sum(b['cost_usd_b'] or 0.0 for b in done),
    }

  def _flush_locked(self) -> None:
    self._state['updated_at'] = _utc_now()
    os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
    tmp = f'{self.path}.tmp.{os.getpid()}'
    with open(tmp, 'w', encoding='utf-8') as f:
      json.dump(self._state, f, indent=2)
    os.replace(tmp, self.path)


def _python_module_for_spec(spec: BenchmarkSpec) -> str:
  base = 'apache_beam.testing.benchmarks.dataflow_benchmark_suite.pipelines'
  if spec.suite == SuiteKind.STREAMING:
    return f'{base}.streaming_pipelines'
  if spec.topology in ('B12', 'B14', 'B18'):
    return f'{base}.batch_ml'
  return f'{base}.batch_analytical'


def _effective_wave_count(spec: BenchmarkSpec, scale: str) -> int:
  if scale == 'full':
    return spec.wave_count
  if scale == 'small':
    return min(spec.wave_count, 2)
  return 1


def build_launch_command(
    *,
    spec: BenchmarkSpec,
    artifacts: BuiltShaArtifacts,
    infra: InfraConfig,
    run_tag: str,
    repetition: int,
    wave_idx: int = 0,
    scale: str = 'full',
    side: str = '',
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
        subnetwork=infra.subnetwork or None,
        scale=scale,
        use_camel_case=True,
    )
    io_args = resolve_benchmark_io_args(
        spec, infra, f'{run_tag}_r{repetition}{suffix}',
        use_camel_case=True, scale=scale, side=side)
    all_args = df_flags + io_args + ['--asyncSubmit=true']
    main_cls = (
        JAVA_STREAMING_MAIN if spec.suite == SuiteKind.STREAMING else JAVA_BATCH_MAIN)
    cmd = [
        os.path.join(artifacts.worktree_dir, 'gradlew'),
        '--no-daemon',
        '-PenableCheckerFramework=false',
        ':sdks:java:testing:dataflow-benchmark-suite:runBenchmark',
        f'-Pbenchmark.mainClass={main_cls}',
        f"-Pbenchmark.args={' '.join(all_args)}",
    ]
    return cmd, job_name

  # Python or Python xlang Java
  py_img = (
      artifacts.python_arm64_container_image
      if spec.worker_pool.is_arm64
      else artifacts.python_container_image)
  java_img = (
      artifacts.java_arm64_container_image
      if spec.worker_pool.is_arm64
      else artifacts.java_container_image)
  df_flags = spec.build_dataflow_flags(
      project=infra.project,
      region=infra.region,
      temp_location=temp_loc,
      staging_location=staging_loc,
      job_name=job_name,
      sdk_container_image=py_img,
      sdk_location=artifacts.python_sdist_path,
      subnetwork=infra.subnetwork or None,
      scale=scale,
      use_camel_case=False,
  )
  if spec.sdk == SdkKind.PYTHON_XLANG_JAVA and java_img:
    df_flags.append(f'--sdk_harness_container_image_overrides=.*java.*,{java_img}')
  io_args = resolve_benchmark_io_args(
      spec, infra, f'{run_tag}_r{repetition}{suffix}',
      use_camel_case=False, scale=scale, side=side)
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


def _gcs_prefix_non_empty(uri: str) -> bool:
  proc = subprocess.run(['gcloud', 'storage', 'ls', uri], capture_output=True, text=True)
  return proc.returncode == 0 and bool((proc.stdout or '').strip())


def _materialize_batch_datasets(
    *,
    specs: Sequence[BenchmarkSpec],
    artifacts: BuiltShaArtifacts,
    infra: InfraConfig,
    scale: str,
    env: Dict[str, str],
    dry_run: bool,
    skip_existing: bool = True,
    state_store: Optional[LiveStateStore] = None,
) -> None:
  """Materializes required batch datasets on Dataflow using built SDK containers."""
  needed = required_datasets(specs)
  py_batch_datasets = {
      'kaggle_criteo_scaled',
      'synthetic_media_dicom_blobs',
      'imagenet_1m_jpegs',
      'sentences_2m_nlp',
  }
  ds_base = infra.dataset_base_uri.rstrip('/')

  def _materialize_one(ds_id: str) -> None:
    marker = f'{ds_base}/{ds_id}/'
    if ds_id == 'bigtable_entities_and_avro_signals':
      marker = f'{ds_base}/bigtable_signals_avro/'
    if skip_existing and not dry_run:
      if ds_id == 'sentences_2m_nlp':
        bq_chk = subprocess.run(
            ['bq', 'show', f'{infra.project}:{infra.bq_dataset}.sentences_2m_nlp'],
            capture_output=True, text=True)
        if bq_chk.returncode == 0:
          LOG.info('Dataset %s already exists in BigQuery; skipping.', ds_id)
          if state_store:
            state_store.log_event(f'Reusing existing batch dataset: {ds_id}')
          return
      elif _gcs_prefix_non_empty(marker):
        LOG.info('Dataset %s already materialized at %s; skipping.', ds_id, marker)
        if state_store:
          state_store.log_event(f'Reusing existing batch dataset: {ds_id}')
        return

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
          '--max_num_workers=4',
      ]
      if artifacts.python_container_image:
        cmd.append(f'--sdk_container_image={artifacts.python_container_image}')
        cmd.append('--sdk_location=container')
      if infra.subnetwork:
        cmd.append(f'--subnetwork={infra.subnetwork}')
    else:
      gen_arg_list = [
          '--runner=DataflowRunner',
          f'--project={infra.project}',
          f'--region={infra.region}',
          f'--tempLocation={infra.gcs_bucket.rstrip("/")}/temp/gen-{ds_id}',
          f'--stagingLocation={infra.gcs_bucket.rstrip("/")}/staging/gen-{ds_id}',
          f'--datasetId={ds_id}',
          f'--datasetBaseUri={infra.dataset_base_uri}',
          f'--bigQueryDataset={infra.project}:{infra.bq_dataset}',
          f'--icebergWarehouse={infra.iceberg_warehouse}',
          f'--bigtableInstanceId={infra.bigtable_instance}',
          f'--bigtableInputTableId={infra.bigtable_input_table}',
          f'--scale={scale}',
          '--maxNumWorkers=4',
          '--experiments=use_runner_v2',
      ]
      if artifacts.java_container_image:
        gen_arg_list.append(f'--sdkContainerImage={artifacts.java_container_image}')
      if infra.subnetwork:
        gen_arg_list.append(f'--subnetwork={infra.subnetwork}')
      cmd = [
          os.path.join(artifacts.worktree_dir, 'gradlew'),
          '--no-daemon',
          '-PenableCheckerFramework=false',
          ':sdks:java:testing:dataflow-benchmark-suite:runBenchmark',
          f'-Pbenchmark.mainClass={JAVA_DATASET_GEN_MAIN}',
          f"-Pbenchmark.args={' '.join(gen_arg_list)}",
      ]
    if dry_run:
      LOG.info('[dry-run] Materialize batch dataset %s: %s', ds_id, ' '.join(cmd))
      return
    try:
      if state_store:
        state_store.log_event(f'Materializing batch dataset: {ds_id} (scale={scale})')
      subprocess.check_call(cmd, cwd=artifacts.worktree_dir, env=env)
      if state_store:
        state_store.log_event(f'Materialized batch dataset: {ds_id}')
    except Exception as exc:
      LOG.error('Batch dataset materialization failed for %s: %s', ds_id, exc)
      if state_store:
        state_store.log_event(f'WARNING: Batch dataset {ds_id} failed: {exc}')

  if dry_run:
    for ds_id in needed['batch']:
      _materialize_one(ds_id)
  else:
    with ThreadPoolExecutor(max_workers=4) as pool:
      futs = [pool.submit(_materialize_one, ds_id) for ds_id in needed['batch']]
      for fut in as_completed(futs):
        fut.result()


def _start_streaming_loadgens(
    *,
    specs: Sequence[BenchmarkSpec],
    artifacts: BuiltShaArtifacts,
    infra: InfraConfig,
    scale: str,
    run_tag: str,
    env: Dict[str, str],
    dry_run: bool,
    state_store: Optional[LiveStateStore] = None,
) -> List[str]:
  """Starts external streaming load generators only for the given batch of streaming specs."""
  needed = required_datasets(specs)
  loadgen_job_ids: List[str] = []
  # Determine which transports are needed per streaming dataset in this batch.
  ds_transports: Dict[str, set] = {}
  for s in specs:
    if s.suite != SuiteKind.STREAMING:
      continue
    ds = s.datasets[0]
    ds_transports.setdefault(ds, set())
    if ConnectorKind.PUBSUB_READ in s.sources:
      ds_transports[ds].add('pubsub')
    if ConnectorKind.KAFKA_READ_BALANCED in s.sources:
      ds_transports[ds].add('kafka_64p')
    if ConnectorKind.KAFKA_READ_OVERPARTITIONED in s.sources:
      ds_transports[ds].add('kafka_1024p')
    if s.topology == 'S19':
      ds_transports[ds].add('kafka_64p_right')
    if ConnectorKind.GCS_FILE_WATCH in s.sources:
      ds_transports[ds].add('gcs_files')
    if ConnectorKind.SPANNER_CDC_READ in s.sources:
      ds_transports[ds].add('spanner_cdc')

  for ds_id in needed['streaming']:
    if ds_id == 'periodic_reference_lookup':
      continue
    ds_slug = ds_id.replace('_', '-')
    if ds_id in ('replayed_sentences_50k', 'replayed_imagenet_50k_uris'):
      py_bin = artifacts.python_venv_bin or sys.executable
      topic = infra.pubsub_topic(f'in-{ds_slug}')
      cmd = [
          py_bin, '-m',
          'apache_beam.testing.benchmarks.dataflow_benchmark_suite.pipelines.dataset_generators',
          f'--dataset_id={ds_id}',
          f'--pubsub_output_topic={topic}',
          f'--scale={scale}',
          '--runner=DataflowRunner',
          '--streaming',
          f'--project={infra.project}',
          f'--region={infra.region}',
          f'--temp_location={infra.gcs_bucket.rstrip("/")}/temp/lg-{ds_slug}-{run_tag}',
          f'--staging_location={infra.gcs_bucket.rstrip("/")}/staging/lg-{ds_slug}-{run_tag}',
          '--num_workers=1',
          '--max_num_workers=1',
          '--async_submit',
      ]
      if artifacts.python_container_image:
        cmd.append(f'--sdk_container_image={artifacts.python_container_image}')
        cmd.append('--sdk_location=container')
      if infra.subnetwork:
        cmd.append(f'--subnetwork={infra.subnetwork}')
      if dry_run:
        LOG.info('[dry-run] Launch Python streaming loadgen %s', ds_id)
      else:
        try:
          jid = submit_job(cmd, cwd=artifacts.worktree_dir, env=env)
          loadgen_job_ids.append(jid)
          if state_store:
            state_store.log_event(f'Started streaming replayer {ds_id}: {jid}')
        except Exception as exc:
          LOG.warning('Load generator %s failed to start: %s', ds_id, exc)
          if state_store:
            state_store.log_event(f'WARNING: Load generator {ds_id} failed: {exc}')
      continue

    transports = sorted(ds_transports.get(ds_id, {'pubsub'}))
    for tr_key in transports:
      if tr_key.startswith('kafka'):
        transport = 'kafka'
        if tr_key == 'kafka_1024p':
          k_topic = f'bench-{ds_slug}-1024p'
        elif tr_key == 'kafka_64p_right':
          k_topic = f'bench-{ds_slug}-64p-right'
        else:
          k_topic = f'bench-{ds_slug}-64p'
      else:
        transport = tr_key
        k_topic = f'bench-{ds_slug}-64p'

      tr_short = {
          'pubsub': 'ps',
          'kafka_64p': 'k64',
          'kafka_64p_right': 'k64r',
          'kafka_1024p': 'k1024',
          'gcs_files': 'gcsf',
          'spanner_cdc': 'spcdc',
      }.get(tr_key, tr_key[:8])
      rate = 250 if scale != 'full' else 110000
      lg_name = f'dfbench-lg-{ds_slug[:20]}-{tr_short}-{run_tag}'[:63].replace('_', '-').rstrip('-')
      lg_arg_list = [
          '--runner=DataflowRunner',
          '--streaming=true',
          f'--project={infra.project}',
          f'--region={infra.region}',
          f'--tempLocation={infra.gcs_bucket.rstrip("/")}/temp/{lg_name}',
          f'--stagingLocation={infra.gcs_bucket.rstrip("/")}/staging/{lg_name}',
          f'--jobName={lg_name}',
          f'--transport={transport}',
          f'--ratePerSec={rate}',
          f'--pubsubOutputTopic={infra.pubsub_topic(f"in-{ds_slug}")}',
          f'--kafkaBootstrapServers={infra.kafka_bootstrap_servers}',
          f'--kafkaOutputTopic={k_topic}',
          f'--outputUri={infra.dataset_base_uri.rstrip("/")}/streaming_microbatch',
          f'--spannerInstanceId={infra.spanner_instance}',
          f'--spannerDatabaseId={infra.spanner_database}',
          f'--spannerTable={infra.spanner_table}',
          '--numWorkers=1',
          '--maxNumWorkers=1',
          '--experiments=use_runner_v2,enable_streaming_engine',
          '--asyncSubmit=true',
      ]
      if artifacts.java_container_image:
        lg_arg_list.append(f'--sdkContainerImage={artifacts.java_container_image}')
      if infra.subnetwork:
        lg_arg_list.append(f'--subnetwork={infra.subnetwork}')
      cmd = [
          os.path.join(artifacts.worktree_dir, 'gradlew'),
          '--no-daemon',
          '-PenableCheckerFramework=false',
          ':sdks:java:testing:dataflow-benchmark-suite:runBenchmark',
          f'-Pbenchmark.mainClass={JAVA_LOADGEN_MAIN}',
          f"-Pbenchmark.args={' '.join(lg_arg_list)}",
      ]
      if dry_run:
        LOG.info('[dry-run] Launch streaming load generator %s (%s)', ds_id, tr_key)
      else:
        try:
          jid = submit_job(cmd, cwd=artifacts.worktree_dir, env=env)
          loadgen_job_ids.append(jid)
          if state_store:
            state_store.log_event(f'Started loadgen {ds_id} ({tr_key}): {jid}')
        except Exception as exc:
          LOG.warning('Load generator %s (%s) failed to start: %s', ds_id, tr_key, exc)
          if state_store:
            state_store.log_event(f'WARNING: Loadgen {ds_id} ({tr_key}) failed: {exc}')

  return loadgen_job_ids


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
  parser = argparse.ArgumentParser(
      description=(
          'Run the Dataflow performance benchmark suite (47 Batch B1-B18 + '
          '55 Streaming S1-S22 = 102 benchmarks) on Dataflow against 2 commit '
          'SHAs and compare vCPU time, E2E runtime, and Dataflow cost.'))
  parser.add_argument('--sha-a', required=True, help='Baseline git commit SHA or ref.')
  parser.add_argument('--sha-b', required=True, help='Candidate git commit SHA or ref.')
  parser.add_argument('--label-a', default='', help='Optional human-readable label for SHA A.')
  parser.add_argument('--label-b', default='', help='Optional human-readable label for SHA B.')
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
      help='Artifact Registry / GCR repo root for SDK containers (default: us.gcr.io/<project>/dfbench).')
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
      help='Dataset and worker scale (default: full).')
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
      help='Maximum concurrent Dataflow jobs running in parallel (default: 4).')
  parser.add_argument(
      '--batch-size',
      type=int,
      default=0,
      help='Run benchmarks in sequential waves of N benchmarks to protect quota (0 = single batch).')
  parser.add_argument(
      '--infra-config',
      default='',
      help='Optional JSON file specifying Bigtable, Spanner, Kafka, BQ, subnetwork, and GCS URIs.')
  parser.add_argument(
      '--provision-fixtures',
      action='store_true',
      help='Materialize required datasets and start external streaming load generators.')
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
  parser.add_argument('--python-container-a', default='', help='Pre-built Python SDK container for SHA A.')
  parser.add_argument('--python-container-b', default='', help='Pre-built Python SDK container for SHA B.')
  parser.add_argument('--python-arm64-container-a', default='', help='Pre-built ARM64 Python container for SHA A.')
  parser.add_argument('--python-arm64-container-b', default='', help='Pre-built ARM64 Python container for SHA B.')
  parser.add_argument(
      '--skip-container-build',
      action='store_true',
      help='Skip building/pushing SDK Docker images (use with pre-built images).')
  parser.add_argument(
      '--no-reuse-containers',
      action='store_true',
      help='Force rebuilding SDK containers even if image tags already exist in registry.')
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
      help='Directory where comparison_report.md, JSON, CSV, and live_state.json will be saved.')
  parser.add_argument(
      '--state-file',
      default='',
      help='Path to live_state.json (default: <output-dir>/live_state.json).')
  parser.add_argument(
      '--resume',
      action='store_true',
      help='Resume from existing state-file, skipping benchmarks already marked DONE.')
  parser.add_argument(
      '--dashboard-port',
      type=int,
      default=0,
      help='If > 0, start an embedded live HTTP dashboard on this port during execution.')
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
  docker_repo = args.docker_repo or f'us.gcr.io/{args.project}/dfbench'

  if args.infra_config:
    infra = InfraConfig.from_file(
        args.infra_config, project=args.project, region=args.region, gcs_bucket=args.gcs_bucket)
  else:
    infra = InfraConfig(project=args.project, region=args.region, gcs_bucket=args.gcs_bucket)

  work_dir = args.work_dir or tempfile.mkdtemp(prefix='beam-dfbench-')
  os.makedirs(args.output_dir, exist_ok=True)
  state_file = args.state_file or os.path.join(args.output_dir, 'live_state.json')

  LOG.info(
      'Selected %d benchmarks (%d batch, %d streaming) comparing %s vs %s (scale=%s)',
      len(specs),
      sum(1 for s in specs if s.suite == SuiteKind.BATCH),
      sum(1 for s in specs if s.suite == SuiteKind.STREAMING),
      args.sha_a,
      args.sha_b,
      args.scale)

  state_store: Optional[LiveStateStore] = None
  dashboard_server = None
  if not args.dry_run:
    state_store = LiveStateStore(
        state_file,
        specs=specs,
        meta={
            'sha_a': args.sha_a,
            'sha_b': args.sha_b,
            'label_a': args.label_a or args.sha_a,
            'label_b': args.label_b or args.sha_b,
            'project': infra.project,
            'region': infra.region,
            'scale': args.scale,
            'run_tag': run_tag,
        },
        resume=args.resume,
    )
    if args.dashboard_port > 0:
      dashboard_server = start_dashboard_background(state_file, port=args.dashboard_port)

  artifacts_a: Optional[BuiltShaArtifacts] = None
  artifacts_b: Optional[BuiltShaArtifacts] = None
  active_loadgen_jobs: List[str] = []
  df_client = DataflowApiClient(project=infra.project, region=infra.region)

  env = os.environ.copy()
  env.setdefault('NO_GCE_CHECK', 'true')
  adc_default = os.path.expanduser('~/.config/gcloud/application_default_credentials.json')
  if not env.get('GOOGLE_APPLICATION_CREDENTIALS') and os.path.exists(adc_default):
    env['GOOGLE_APPLICATION_CREDENTIALS'] = adc_default
  if args.java_home:
    env['JAVA_HOME'] = args.java_home
    env['PATH'] = os.path.join(args.java_home, 'bin') + os.pathsep + env.get('PATH', '')

  try:
    if state_store:
      state_store.set_phase('BUILDING_SHA_A', f'Building SDK artifacts for {args.label_a or args.sha_a}')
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
        python_arm64_container_override=args.python_arm64_container_a or None,
        skip_container_build=args.skip_container_build,
        reuse_containers=not args.no_reuse_containers,
        dry_run=args.dry_run,
    )
    if state_store:
      state_store.update_meta({'sha_a': artifacts_a.sha})
      state_store.set_phase('BUILDING_SHA_B', f'Building SDK artifacts for {args.label_b or args.sha_b}')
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
        python_arm64_container_override=args.python_arm64_container_b or None,
        skip_container_build=args.skip_container_build,
        reuse_containers=not args.no_reuse_containers,
        dry_run=args.dry_run,
    )
    if state_store:
      state_store.update_meta({'sha_b': artifacts_b.sha})

    if args.dry_run:
      if args.provision_fixtures:
        ensure_core_gcp_fixtures(infra, specs, scale=args.scale, dry_run=True)
        _materialize_batch_datasets(
            specs=specs, artifacts=artifacts_a, infra=infra, scale=args.scale, env=env, dry_run=True)
      plan: List[Dict[str, Any]] = []
      for spec in specs:
        wcount = _effective_wave_count(spec, args.scale)
        for rep in range(1, args.repetitions + 1):
          for w in range(wcount):
            cmd_a, name_a = build_launch_command(
                spec=spec, artifacts=artifacts_a, infra=infra, run_tag=run_tag,
                repetition=rep, wave_idx=w, scale=args.scale, side='A')
            cmd_b, name_b = build_launch_command(
                spec=spec, artifacts=artifacts_b, infra=infra, run_tag=run_tag,
                repetition=rep, wave_idx=w, scale=args.scale, side='B')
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

    if args.provision_fixtures:
      if state_store:
        state_store.set_phase('PROVISIONING', 'Creating GCP fixtures and batch datasets')
      ensure_core_gcp_fixtures(infra, specs, scale=args.scale, dry_run=False)
      _materialize_batch_datasets(
          specs=specs,
          artifacts=artifacts_a,
          infra=infra,
          scale=args.scale,
          env=env,
          dry_run=False,
          skip_existing=True,
          state_store=state_store,
      )

    # Filter out already-DONE benchmarks if resuming.
    # Defer FlexRS benchmarks to the final batch so Dataflow FlexRS queuing
    # (which can wait up to 6 hours for preemptible capacity) never head-of-line
    # blocks on-demand batch and streaming benchmarks.
    pending_specs = [
        s for s in specs
        if not (args.resume and state_store and state_store.is_completed(s.id))
    ]
    non_flexrs = [s for s in pending_specs if s.scheduling_mode != SchedulingMode.FLEXRS]
    flexrs_only = [s for s in pending_specs if s.scheduling_mode == SchedulingMode.FLEXRS]
    batch_sz = args.batch_size if args.batch_size > 0 else max(1, len(pending_specs))
    batches = [non_flexrs[i:i + batch_sz] for i in range(0, len(non_flexrs), batch_sz)]
    if flexrs_only:
      batches.append(flexrs_only)

    def _run_one_job(
        side: str,
        spec: BenchmarkSpec,
        artifacts: BuiltShaArtifacts,
        rep: int,
        wave_idx: int,
    ) -> Optional[JobRunMetrics]:
      if state_store:
        state_store.record_submitting(spec.id, side)
      try:
        if spec.worker_pool.is_arm64:
          if spec.sdk == SdkKind.JAVA and not artifacts.java_arm64_container_image:
            raise RuntimeError('ARM64 Java SDK container unavailable on this host')
          if spec.sdk != SdkKind.JAVA and not artifacts.python_arm64_container_image:
            raise RuntimeError('ARM64 Python SDK container unavailable on this host')
        cmd, _ = build_launch_command(
            spec=spec,
            artifacts=artifacts,
            infra=infra,
            run_tag=run_tag,
            repetition=rep,
            wave_idx=wave_idx,
            scale=args.scale,
            side=side)
        job_env = env.copy()
        if spec.sdk in (SdkKind.PYTHON, SdkKind.PYTHON_XLANG_JAVA):
          svc_overrides: Dict[str, str] = {}
          if artifacts.xlang_gcp_expansion_jar:
            for k in (
                'sdks:java:io:google-cloud-platform:expansion-service:build',
                'sdks:java:io:google-cloud-platform:expansion-service:shadowJar',
                ':sdks:java:io:google-cloud-platform:expansion-service:build',
                ':sdks:java:io:google-cloud-platform:expansion-service:shadowJar',
            ):
              svc_overrides[k] = artifacts.xlang_gcp_expansion_jar
          if artifacts.xlang_io_expansion_jar:
            for k in (
                'sdks:java:io:expansion-service:build',
                'sdks:java:io:expansion-service:shadowJar',
                ':sdks:java:io:expansion-service:build',
                ':sdks:java:io:expansion-service:shadowJar',
            ):
              svc_overrides[k] = artifacts.xlang_io_expansion_jar
          if svc_overrides:
            job_env['BEAM_SERVICE_OVERRIDES'] = json.dumps(svc_overrides)
        job_id = submit_job(cmd, cwd=artifacts.worktree_dir, env=job_env)
        console_url = (
            f'https://console.cloud.google.com/dataflow/jobs/{infra.region}/{job_id}'
            f'?project={infra.project}')
        if state_store:
          state_store.record_running(spec.id, side, job_id, console_url)
        metrics = df_client.wait_and_collect(
            spec=spec,
            sha=artifacts.sha,
            repetition=rep,
            job_id=job_id,
            streaming_warmup_sec=args.streaming_warmup_mins * 60,
            streaming_soak_sec=args.streaming_soak_mins * 60,
            metrics_settle_sec=args.metrics_settle_sec,
        )
        if state_store:
          state_store.record_result(spec.id, side, metrics)
        return metrics
      except Exception as exc:
        LOG.error('Benchmark [%s %s] failed: %s', spec.id, side, exc)
        if state_store:
          state_store.record_error(spec.id, side, str(exc))
        return None

    for b_idx, batch_specs in enumerate(batches, start=1):
      batch_ids = ', '.join(s.id for s in batch_specs)
      batch_label = f'Batch {b_idx}/{len(batches)}: {batch_ids}'
      LOG.info('=== Starting %s ===', batch_label)
      if state_store:
        state_store.set_phase(f'RUNNING_BATCH_{b_idx}_OF_{len(batches)}', batch_label)

      batch_loadgens: List[str] = []
      if args.provision_fixtures and any(s.suite == SuiteKind.STREAMING for s in batch_specs):
        batch_loadgens = _start_streaming_loadgens(
            specs=batch_specs,
            artifacts=artifacts_a,
            infra=infra,
            scale=args.scale,
            run_tag=f'{run_tag}b{b_idx}',
            env=env,
            dry_run=False,
            state_store=state_store,
        )
        active_loadgen_jobs.extend(batch_loadgens)

      tasks: List[Tuple[str, BenchmarkSpec, BuiltShaArtifacts, int, int]] = []
      for spec in batch_specs:
        wcount = _effective_wave_count(spec, args.scale)
        for rep in range(1, args.repetitions + 1):
          for w in range(wcount):
            tasks.append(('A', spec, artifacts_a, rep, w))
            tasks.append(('B', spec, artifacts_b, rep, w))

      try:
        with ThreadPoolExecutor(max_workers=max(1, args.max_parallel_jobs)) as pool:
          futures = [
              pool.submit(_run_one_job, side, spec, art, rep, w)
              for side, spec, art, rep, w in tasks
          ]
          for fut in as_completed(futures):
            fut.result()
      finally:
        for lg_job_id in batch_loadgens:
          try:
            df_client.stop_streaming_job(lg_job_id, drain=False)
          except Exception as exc:
            LOG.warning('Failed to stop loadgen job %s: %s', lg_job_id, exc)
          if lg_job_id in active_loadgen_jobs:
            active_loadgen_jobs.remove(lg_job_id)

      # Write incremental Markdown/JSON/CSV reports after every batch
      if state_store:
        runs_a, runs_b = state_store.get_saved_runs()
        comparisons = compare_runs(artifacts_a.sha, artifacts_b.sha, runs_a, runs_b)
        write_comparison_artifacts(
            args.output_dir, artifacts_a.sha, artifacts_b.sha, comparisons, runs_a, runs_b)

    if state_store:
      state_store.set_phase('COMPLETED', f'Finished all {len(batches)} batch(es)')
      runs_a, runs_b = state_store.get_saved_runs()
      comparisons = compare_runs(artifacts_a.sha, artifacts_b.sha, runs_a, runs_b)
      print()
      print(render_terminal_table(artifacts_a.sha, artifacts_b.sha, comparisons))
      written = write_comparison_artifacts(
          args.output_dir, artifacts_a.sha, artifacts_b.sha, comparisons, runs_a, runs_b)
      print(f"\nReports written: {written['markdown']}, {written['json']}, {written['csv']}")
    return 0
  finally:
    for lg_job_id in list(active_loadgen_jobs):
      try:
        df_client.stop_streaming_job(lg_job_id, drain=False)
      except Exception as exc:
        LOG.warning('Failed to stop load generator job %s: %s', lg_job_id, exc)
    if dashboard_server is not None:
      dashboard_server.shutdown()
    if not args.keep_worktrees and not args.dry_run:
      if artifacts_a is not None:
        cleanup_worktree(repo_root, artifacts_a)
      if artifacts_b is not None:
        cleanup_worktree(repo_root, artifacts_b)


if __name__ == '__main__':
  sys.exit(main())
