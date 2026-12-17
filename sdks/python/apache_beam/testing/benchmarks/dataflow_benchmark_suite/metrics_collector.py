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
"""Dataflow v1b3 REST client for job lifecycle polling and billing metric extraction."""

from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from datetime import timezone
import json
import logging
import re
import subprocess
import time
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple
import urllib.error
import urllib.parse
import urllib.request

from .catalog import BenchmarkSpec
from .catalog import SuiteKind
from .pricing import CostBreakdown
from .pricing import calculate_dataflow_cost

LOG = logging.getLogger(__name__)

DATAFLOW_API_BASE = 'https://dataflow.googleapis.com/v1b3'
TERMINAL_JOB_STATES = frozenset({
    'JOB_STATE_DONE',
    'JOB_STATE_FAILED',
    'JOB_STATE_CANCELLED',
    'JOB_STATE_UPDATED',
    'JOB_STATE_DRAINED',
})

WORKER_START_RE = re.compile(
    r'All workers have finished the startup processes and began to receive work requests')
WORKER_STOP_RE = re.compile(r'Stopping worker pool')


@dataclass
class JobRunMetrics:
  """Collected performance and billing metrics for a single Dataflow job run."""
  benchmark_id: str
  sha: str
  repetition: int
  job_id: str
  project: str
  region: str
  state: str
  console_url: str
  e2e_runtime_sec: float
  active_worker_runtime_sec: Optional[float]
  boot_teardown_sec: Optional[float]
  vcpu_time_sec: float
  memory_gib_hr: float
  shuffle_gib: float
  streaming_gib: float
  secu_hr: float
  gpu_hr: float
  cost_breakdown: CostBreakdown
  raw_system_metrics: Dict[str, float] = field(default_factory=dict)

  @property
  def vcpu_hours(self) -> float:
    return self.vcpu_time_sec / 3600.0

  @property
  def dataflow_cost_usd(self) -> float:
    return self.cost_breakdown.total_cost_usd

  def to_dict(self) -> Dict[str, Any]:
    return {
        'benchmark_id': self.benchmark_id,
        'sha': self.sha,
        'repetition': self.repetition,
        'job_id': self.job_id,
        'project': self.project,
        'region': self.region,
        'state': self.state,
        'console_url': self.console_url,
        'e2e_runtime_sec': round(self.e2e_runtime_sec, 3),
        'active_worker_runtime_sec': (
            round(self.active_worker_runtime_sec, 3)
            if self.active_worker_runtime_sec is not None
            else None),
        'boot_teardown_sec': (
            round(self.boot_teardown_sec, 3)
            if self.boot_teardown_sec is not None
            else None),
        'vcpu_time_sec': round(self.vcpu_time_sec, 3),
        'vcpu_hours': round(self.vcpu_hours, 6),
        'memory_gib_hr': round(self.memory_gib_hr, 6),
        'shuffle_gib': round(self.shuffle_gib, 6),
        'streaming_gib': round(self.streaming_gib, 6),
        'secu_hr': round(self.secu_hr, 6),
        'gpu_hr': round(self.gpu_hr, 6),
        'dataflow_cost_usd': round(self.dataflow_cost_usd, 6),
        'cost_breakdown': self.cost_breakdown.to_dict(),
        'raw_system_metrics': self.raw_system_metrics,
    }


def parse_rfc3339(ts: Optional[str]) -> Optional[datetime]:
  if not ts:
    return None
  normalized = ts.replace('Z', '+00:00')
  return datetime.fromisoformat(normalized).astimezone(timezone.utc)


def extract_system_metrics(metrics_response: Dict[str, Any]) -> Dict[str, float]:
  """Extracts top-level Dataflow v1b3 billing counters from a jobs.getMetrics payload."""
  out: Dict[str, float] = {}
  for entry in metrics_response.get('metrics', []):
    name_obj = entry.get('name', {})
    origin = name_obj.get('origin', '')
    context = name_obj.get('context', {})
    # System/billing metrics have origin == 'dataflow/v1b3' and no step context.
    if origin == 'dataflow/v1b3' and not context.get('step'):
      metric_name = name_obj.get('name', '')
      scalar = entry.get('scalar')
      if metric_name and scalar is not None:
        try:
          out[metric_name] = float(scalar)
        except (TypeError, ValueError):
          pass
  return out


def extract_worker_interval(messages: List[Dict[str, Any]]) -> Tuple[Optional[datetime], Optional[datetime]]:
  """Extracts earliest worker startup and latest worker pool stop timestamps."""
  start_dt: Optional[datetime] = None
  stop_dt: Optional[datetime] = None
  for msg in messages:
    text = msg.get('messageText', '') or ''
    ts = parse_rfc3339(msg.get('time'))
    if not ts:
      continue
    if WORKER_START_RE.search(text):
      if start_dt is None or ts < start_dt:
        start_dt = ts
    if WORKER_STOP_RE.search(text):
      if stop_dt is None or ts > stop_dt:
        stop_dt = ts
  return start_dt, stop_dt


def build_job_run_metrics(
    *,
    spec: BenchmarkSpec,
    sha: str,
    repetition: int,
    project: str,
    region: str,
    job_info: Dict[str, Any],
    metrics_response: Dict[str, Any],
    messages: Optional[List[Dict[str, Any]]] = None,
) -> JobRunMetrics:
  """Builds a complete JobRunMetrics record from raw Dataflow v1b3 API responses."""
  job_id = job_info.get('id', '')
  state = job_info.get('currentState', 'JOB_STATE_UNKNOWN')
  start_dt = parse_rfc3339(job_info.get('startTime') or job_info.get('createTime'))
  end_dt = parse_rfc3339(job_info.get('currentStateTime'))
  e2e_sec = max(0.0, (end_dt - start_dt).total_seconds()) if (start_dt and end_dt) else 0.0

  active_sec: Optional[float] = None
  boot_teardown_sec: Optional[float] = None
  if messages:
    w_start, w_stop = extract_worker_interval(messages)
    if w_start and (w_stop or end_dt):
      effective_stop = w_stop or end_dt
      active_sec = max(0.0, (effective_stop - w_start).total_seconds())
      boot_teardown_sec = max(0.0, e2e_sec - active_sec)

  sys_metrics = extract_system_metrics(metrics_response)
  cost = calculate_dataflow_cost(
      sys_metrics,
      suite=spec.suite,
      scheduling_mode=spec.scheduling_mode,
      gpu_type=spec.worker_pool.gpu_type,
  )

  vcpu_sec = sys_metrics.get('TotalVcpuTime', 0.0)
  mem_gib_hr = sys_metrics.get('TotalMemoryUsage', 0.0) / 1024.0 / 3600.0
  shuffle_gib = sys_metrics.get(
      'BillableShuffleDataProcessed',
      sys_metrics.get('TotalShuffleDataProcessed', 0.0))
  streaming_gib = sys_metrics.get('TotalStreamingDataProcessed', 0.0)
  secu_hr = sys_metrics.get('TotalSeCuUsage', 0.0)
  gpu_hr = sys_metrics.get('TotalGpuTime', 0.0) / 3600.0

  return JobRunMetrics(
      benchmark_id=spec.id,
      sha=sha,
      repetition=repetition,
      job_id=job_id,
      project=project,
      region=region,
      state=state,
      console_url=f'https://console.cloud.google.com/dataflow/jobs/{region}/{job_id}?project={project}',
      e2e_runtime_sec=e2e_sec,
      active_worker_runtime_sec=active_sec,
      boot_teardown_sec=boot_teardown_sec,
      vcpu_time_sec=vcpu_sec,
      memory_gib_hr=mem_gib_hr,
      shuffle_gib=shuffle_gib,
      streaming_gib=streaming_gib,
      secu_hr=secu_hr,
      gpu_hr=gpu_hr,
      cost_breakdown=cost,
      raw_system_metrics=sys_metrics,
  )


class DataflowApiClient:
  """Lightweight authenticated Dataflow v1b3 REST API client using ADC or gcloud."""

  def __init__(self, project: str, region: str = 'us-central1'):
    self.project = project
    self.region = region
    self._credentials = None

  def _get_access_token(self) -> str:
    try:
      import google.auth
      import google.auth.transport.requests
      if self._credentials is None:
        self._credentials, _ = google.auth.default(
            scopes=['https://www.googleapis.com/auth/cloud-platform'])
      if not self._credentials.valid:
        self._credentials.refresh(google.auth.transport.requests.Request())
      return self._credentials.token
    except Exception:
      token = subprocess.check_output(
          ['gcloud', 'auth', 'print-access-token'], text=True).strip()
      return token

  def _request(
      self,
      method: str,
      path: str,
      body: Optional[Dict[str, Any]] = None,
      query: Optional[Dict[str, str]] = None,
  ) -> Dict[str, Any]:
    url = f'{DATAFLOW_API_BASE}/{path.lstrip("/")}'
    if query:
      url += '?' + urllib.parse.urlencode(query)
    data = json.dumps(body).encode('utf-8') if body is not None else None
    headers = {
        'Authorization': f'Bearer {self._get_access_token()}',
        'Accept': 'application/json',
    }
    if data is not None:
      headers['Content-Type'] = 'application/json'
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=60) as resp:
      raw = resp.read().decode('utf-8')
      return json.loads(raw) if raw else {}

  def get_job(self, job_id: str) -> Dict[str, Any]:
    return self._request(
        'GET',
        f'projects/{self.project}/locations/{self.region}/jobs/{job_id}',
        query={'view': 'JOB_VIEW_ALL'})

  def get_job_metrics(self, job_id: str) -> Dict[str, Any]:
    return self._request(
        'GET',
        f'projects/{self.project}/locations/{self.region}/jobs/{job_id}/metrics')

  def list_messages(self, job_id: str, max_pages: int = 10) -> List[Dict[str, Any]]:
    messages: List[Dict[str, Any]] = []
    page_token: Optional[str] = None
    for _ in range(max_pages):
      query: Dict[str, str] = {'minimumImportance': 'JOB_MESSAGE_BASIC', 'pageSize': '500'}
      if page_token:
        query['pageToken'] = page_token
      resp = self._request(
          'GET',
          f'projects/{self.project}/locations/{self.region}/jobs/{job_id}/messages',
          query=query)
      messages.extend(resp.get('jobMessages', []))
      page_token = resp.get('nextPageToken')
      if not page_token:
        break
    return messages

  def stop_streaming_job(self, job_id: str, drain: bool = True) -> Dict[str, Any]:
    target_state = 'JOB_STATE_DRAINED' if drain else 'JOB_STATE_CANCELLED'
    try:
      return self._request(
          'PUT',
          f'projects/{self.project}/locations/{self.region}/jobs/{job_id}',
          body={'requestedState': target_state})
    except urllib.error.HTTPError:
      if drain:
        LOG.warning('Drain failed for %s; falling back to cancel.', job_id)
        return self._request(
            'PUT',
            f'projects/{self.project}/locations/{self.region}/jobs/{job_id}',
            body={'requestedState': 'JOB_STATE_CANCELLED'})
      raise

  def wait_and_collect(
      self,
      *,
      spec: BenchmarkSpec,
      sha: str,
      repetition: int,
      job_id: str,
      poll_interval_sec: int = 30,
      streaming_warmup_sec: int = 1800,
      streaming_soak_sec: int = 1800,
      metrics_settle_sec: int = 120,
      timeout_sec: int = 14400,
  ) -> JobRunMetrics:
    """Monitors a Dataflow job until completion (or streaming soak + drain) and extracts metrics."""
    started = time.monotonic()
    target_soak_sec = streaming_warmup_sec + streaming_soak_sec
    # Start the streaming warmup+soak countdown only after workers actually boot
    # and report active execution (CurrentVcpuCount > 0, TotalVcpuTime > 0, or
    # TotalStreamingDataProcessed > 0) so VM boot variance does not skew soak duration.
    active_started_at: Optional[float] = None
    streaming_deadline: Optional[float] = None
    max_boot_wait_sec = min(timeout_sec, max(900, target_soak_sec))
    drain_requested_at: Optional[float] = None
    cancel_requested = False

    while True:
      job = self.get_job(job_id)
      state = job.get('currentState', 'JOB_STATE_UNKNOWN')
      now = time.monotonic()
      elapsed = now - started
      LOG.info('[%s %s rep=%d] job=%s state=%s elapsed=%.0fs active=%s',
               spec.id, sha[:10], repetition, job_id, state, elapsed,
               f'{now - active_started_at:.0f}s' if active_started_at is not None else 'booting')

      if state in TERMINAL_JOB_STATES:
        break

      if spec.suite == SuiteKind.STREAMING and active_started_at is None:
        if state == 'JOB_STATE_RUNNING':
          try:
            sys_m = extract_system_metrics(self.get_job_metrics(job_id))
          except Exception as exc:
            LOG.debug('[%s %s] Transient get_job_metrics error while waiting for workers: %s',
                      spec.id, sha[:10], exc)
            sys_m = {}
          cur_vcpu = sys_m.get('CurrentVcpuCount', 0.0)
          tot_vcpu = sys_m.get('TotalVcpuTime', 0.0)
          tot_stream = sys_m.get('TotalStreamingDataProcessed', 0.0)
          if cur_vcpu > 0.0 or tot_vcpu > 0.0 or tot_stream > 0.0:
            active_started_at = now
            streaming_deadline = active_started_at + target_soak_sec
            LOG.info(
                '[%s %s] Workers active after %.0fs boot (CurrentVcpuCount=%.0f, TotalVcpuTime=%.0fs); '
                'starting %ds warmup+soak timer.',
                spec.id, sha[:10], elapsed, cur_vcpu, tot_vcpu, target_soak_sec)
        if active_started_at is None and elapsed >= max_boot_wait_sec:
          LOG.warning(
              '[%s %s] Workers did not report active within %.0fs; falling back to submission-time soak deadline.',
              spec.id, sha[:10], max_boot_wait_sec)
          active_started_at = now
          streaming_deadline = active_started_at + target_soak_sec

      if (spec.suite == SuiteKind.STREAMING
          and drain_requested_at is None
          and streaming_deadline is not None
          and now >= streaming_deadline):
        LOG.info('[%s %s] Streaming active warmup+soak (%ds) elapsed; draining job %s.',
                 spec.id, sha[:10], target_soak_sec, job_id)
        self.stop_streaming_job(job_id, drain=True)
        drain_requested_at = now
      elif (drain_requested_at is not None and not cancel_requested
            and (now - drain_requested_at) >= 300):
        # Some continuous-watch streaming sources (e.g. FileIO.match().continuously)
        # do not complete Dataflow Drain promptly; fall back to Cancel after 5 min.
        LOG.warning(
            '[%s %s] Job %s still %s 300s after drain request; cancelling.',
            spec.id, sha[:10], job_id, state)
        self.stop_streaming_job(job_id, drain=False)
        cancel_requested = True

      if elapsed > timeout_sec:
        LOG.warning('[%s %s] Timeout %.0fs reached for job %s; cancelling.',
                    spec.id, sha[:10], timeout_sec, job_id)
        self.stop_streaming_job(job_id, drain=False)
        break

      time.sleep(poll_interval_sec)

    if metrics_settle_sec > 0:
      LOG.info('[%s %s] Waiting %ds for Dataflow billing metrics to settle...',
               spec.id, sha[:10], metrics_settle_sec)
      time.sleep(metrics_settle_sec)

    final_job = self.get_job(job_id)
    metrics_resp = self.get_job_metrics(job_id)
    messages = self.list_messages(job_id)
    return build_job_run_metrics(
        spec=spec,
        sha=sha,
        repetition=repetition,
        project=self.project,
        region=self.region,
        job_info=final_job,
        metrics_response=metrics_resp,
        messages=messages,
    )
