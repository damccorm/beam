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
"""Aggregates N repetitions per SHA and compares vCPU time, E2E runtime, and Dataflow cost."""

import csv
from dataclasses import dataclass
import json
import math
import os
import statistics
from typing import Any
from typing import Dict
from typing import Iterable
from typing import List
from typing import Optional
from typing import Sequence

from .catalog import BENCHMARKS_BY_ID
from .metrics_collector import JobRunMetrics


@dataclass
class AggregatedMetrics:
  """Median and spread across N repetitions for one (benchmark, sha) pair."""
  benchmark_id: str
  sha: str
  num_runs: int
  num_succeeded: int
  vcpu_time_sec_median: float
  e2e_runtime_sec_median: float
  active_runtime_sec_median: Optional[float]
  dataflow_cost_usd_median: float
  memory_gib_hr_median: float
  shuffle_or_streaming_gib_median: float
  secu_hr_median: float
  gpu_hr_median: float
  vcpu_cv_pct: float
  runtime_cv_pct: float
  cost_cv_pct: float
  job_urls: List[str]

  def to_dict(self) -> Dict[str, Any]:
    return {
        'benchmark_id': self.benchmark_id,
        'sha': self.sha,
        'num_runs': self.num_runs,
        'num_succeeded': self.num_succeeded,
        'vcpu_time_sec': round(self.vcpu_time_sec_median, 3),
        'vcpu_hours': round(self.vcpu_time_sec_median / 3600.0, 6),
        'e2e_runtime_sec': round(self.e2e_runtime_sec_median, 3),
        'active_runtime_sec': (
            round(self.active_runtime_sec_median, 3)
            if self.active_runtime_sec_median is not None
            else None),
        'dataflow_cost_usd': round(self.dataflow_cost_usd_median, 6),
        'memory_gib_hr': round(self.memory_gib_hr_median, 6),
        'shuffle_or_streaming_gib': round(self.shuffle_or_streaming_gib_median, 6),
        'secu_hr': round(self.secu_hr_median, 6),
        'gpu_hr': round(self.gpu_hr_median, 6),
        'vcpu_cv_pct': round(self.vcpu_cv_pct, 2),
        'runtime_cv_pct': round(self.runtime_cv_pct, 2),
        'cost_cv_pct': round(self.cost_cv_pct, 2),
        'job_urls': self.job_urls,
    }


@dataclass
class BenchmarkComparison:
  """Side-by-side SHA A vs SHA B comparison for a single instantiated benchmark."""
  benchmark_id: str
  suite: str
  sdk: str
  sha_a: str
  sha_b: str
  a: AggregatedMetrics
  b: AggregatedMetrics
  vcpu_delta_pct: Optional[float]
  e2e_runtime_delta_pct: Optional[float]
  cost_delta_pct: Optional[float]

  def to_dict(self) -> Dict[str, Any]:
    return {
        'benchmark_id': self.benchmark_id,
        'suite': self.suite,
        'sdk': self.sdk,
        'sha_a': self.sha_a,
        'sha_b': self.sha_b,
        'vcpu_time_sec_a': round(self.a.vcpu_time_sec_median, 3),
        'vcpu_time_sec_b': round(self.b.vcpu_time_sec_median, 3),
        'vcpu_delta_pct': (
            round(self.vcpu_delta_pct, 2) if self.vcpu_delta_pct is not None else None),
        'e2e_runtime_sec_a': round(self.a.e2e_runtime_sec_median, 3),
        'e2e_runtime_sec_b': round(self.b.e2e_runtime_sec_median, 3),
        'e2e_runtime_delta_pct': (
            round(self.e2e_runtime_delta_pct, 2)
            if self.e2e_runtime_delta_pct is not None
            else None),
        'dataflow_cost_usd_a': round(self.a.dataflow_cost_usd_median, 6),
        'dataflow_cost_usd_b': round(self.b.dataflow_cost_usd_median, 6),
        'cost_delta_pct': (
            round(self.cost_delta_pct, 2) if self.cost_delta_pct is not None else None),
        'metrics_a': self.a.to_dict(),
        'metrics_b': self.b.to_dict(),
    }


def _pct_delta(a_val: float, b_val: float) -> Optional[float]:
  if a_val <= 0.0:
    return None
  return ((b_val - a_val) / a_val) * 100.0


def _cv_pct(values: Sequence[float]) -> float:
  if len(values) < 2:
    return 0.0
  mean = statistics.mean(values)
  if mean <= 0.0:
    return 0.0
  return (statistics.stdev(values) / mean) * 100.0


def aggregate_runs(runs: Sequence[JobRunMetrics]) -> AggregatedMetrics:
  if not runs:
    raise ValueError('Cannot aggregate empty run list')
  bid = runs[0].benchmark_id
  sha = runs[0].sha
  succeeded = [
      r for r in runs
      if r.state in ('JOB_STATE_DONE', 'JOB_STATE_DRAINED', 'JOB_STATE_CANCELLED')
  ]
  sample = succeeded if succeeded else list(runs)

  vcpu_vals = [r.vcpu_time_sec for r in sample]
  rt_vals = [r.e2e_runtime_sec for r in sample]
  active_vals = [
      r.active_worker_runtime_sec for r in sample if r.active_worker_runtime_sec is not None
  ]
  cost_vals = [r.dataflow_cost_usd for r in sample]
  mem_vals = [r.memory_gib_hr for r in sample]
  shuf_vals = [max(r.shuffle_gib, r.streaming_gib) for r in sample]
  secu_vals = [r.secu_hr for r in sample]
  gpu_vals = [r.gpu_hr for r in sample]

  return AggregatedMetrics(
      benchmark_id=bid,
      sha=sha,
      num_runs=len(runs),
      num_succeeded=len(succeeded),
      vcpu_time_sec_median=statistics.median(vcpu_vals),
      e2e_runtime_sec_median=statistics.median(rt_vals),
      active_runtime_sec_median=(
          statistics.median(active_vals) if active_vals else None),
      dataflow_cost_usd_median=statistics.median(cost_vals),
      memory_gib_hr_median=statistics.median(mem_vals),
      shuffle_or_streaming_gib_median=statistics.median(shuf_vals),
      secu_hr_median=statistics.median(secu_vals),
      gpu_hr_median=statistics.median(gpu_vals),
      vcpu_cv_pct=_cv_pct(vcpu_vals),
      runtime_cv_pct=_cv_pct(rt_vals),
      cost_cv_pct=_cv_pct(cost_vals),
      job_urls=[r.console_url for r in runs],
  )


def compare_runs(
    sha_a: str,
    sha_b: str,
    runs_a: Iterable[JobRunMetrics],
    runs_b: Iterable[JobRunMetrics],
) -> List[BenchmarkComparison]:
  by_id_a: Dict[str, List[JobRunMetrics]] = {}
  by_id_b: Dict[str, List[JobRunMetrics]] = {}
  for r in runs_a:
    by_id_a.setdefault(r.benchmark_id, []).append(r)
  for r in runs_b:
    by_id_b.setdefault(r.benchmark_id, []).append(r)

  common_ids = [bid for bid in BENCHMARKS_BY_ID if bid in by_id_a and bid in by_id_b]
  # Also include any non-catalog IDs in deterministic order.
  for bid in sorted(set(by_id_a).intersection(by_id_b)):
    if bid not in common_ids:
      common_ids.append(bid)

  comparisons: List[BenchmarkComparison] = []
  for bid in common_ids:
    agg_a = aggregate_runs(by_id_a[bid])
    agg_b = aggregate_runs(by_id_b[bid])
    spec = BENCHMARKS_BY_ID.get(bid)
    comparisons.append(
        BenchmarkComparison(
            benchmark_id=bid,
            suite=spec.suite.value if spec else 'unknown',
            sdk=spec.sdk.value if spec else 'unknown',
            sha_a=sha_a,
            sha_b=sha_b,
            a=agg_a,
            b=agg_b,
            vcpu_delta_pct=_pct_delta(agg_a.vcpu_time_sec_median, agg_b.vcpu_time_sec_median),
            e2e_runtime_delta_pct=_pct_delta(
                agg_a.e2e_runtime_sec_median, agg_b.e2e_runtime_sec_median),
            cost_delta_pct=_pct_delta(
                agg_a.dataflow_cost_usd_median, agg_b.dataflow_cost_usd_median),
        ))
  return comparisons


def _geomean_delta_pct(pairs: Sequence[tuple]) -> Optional[float]:
  ratios = [b / a for a, b in pairs if a > 0.0 and b > 0.0]
  if not ratios:
    return None
  gm = math.exp(sum(math.log(r) for r in ratios) / len(ratios))
  return (gm - 1.0) * 100.0


def _fmt_delta(delta: Optional[float]) -> str:
  if delta is None:
    return 'N/A'
  return f'{delta:+.2f}%'


def compute_summary(comparisons: Sequence[BenchmarkComparison]) -> Dict[str, Any]:
  """Computes overall, batch, and streaming totals and geometric-mean deltas."""
  def _summarize(subset: Sequence[BenchmarkComparison]) -> Dict[str, Any]:
    total_vcpu_a = sum(c.a.vcpu_time_sec_median for c in subset)
    total_vcpu_b = sum(c.b.vcpu_time_sec_median for c in subset)
    total_rt_a = sum(c.a.e2e_runtime_sec_median for c in subset)
    total_rt_b = sum(c.b.e2e_runtime_sec_median for c in subset)
    total_cost_a = sum(c.a.dataflow_cost_usd_median for c in subset)
    total_cost_b = sum(c.b.dataflow_cost_usd_median for c in subset)
    return {
        'count': len(subset),
        'total_vcpu_sec_a': round(total_vcpu_a, 2),
        'total_vcpu_sec_b': round(total_vcpu_b, 2),
        'total_vcpu_delta_pct': (
            round(_pct_delta(total_vcpu_a, total_vcpu_b), 2)
            if _pct_delta(total_vcpu_a, total_vcpu_b) is not None else None),
        'geomean_vcpu_delta_pct': (
            round(_geomean_delta_pct([(c.a.vcpu_time_sec_median, c.b.vcpu_time_sec_median) for c in subset]), 2)
            if _geomean_delta_pct([(c.a.vcpu_time_sec_median, c.b.vcpu_time_sec_median) for c in subset]) is not None else None),
        'total_e2e_runtime_sec_a': round(total_rt_a, 2),
        'total_e2e_runtime_sec_b': round(total_rt_b, 2),
        'total_e2e_runtime_delta_pct': (
            round(_pct_delta(total_rt_a, total_rt_b), 2)
            if _pct_delta(total_rt_a, total_rt_b) is not None else None),
        'geomean_e2e_runtime_delta_pct': (
            round(_geomean_delta_pct([(c.a.e2e_runtime_sec_median, c.b.e2e_runtime_sec_median) for c in subset]), 2)
            if _geomean_delta_pct([(c.a.e2e_runtime_sec_median, c.b.e2e_runtime_sec_median) for c in subset]) is not None else None),
        'total_cost_usd_a': round(total_cost_a, 4),
        'total_cost_usd_b': round(total_cost_b, 4),
        'total_cost_delta_pct': (
            round(_pct_delta(total_cost_a, total_cost_b), 2)
            if _pct_delta(total_cost_a, total_cost_b) is not None else None),
        'geomean_cost_delta_pct': (
            round(_geomean_delta_pct([(c.a.dataflow_cost_usd_median, c.b.dataflow_cost_usd_median) for c in subset]), 2)
            if _geomean_delta_pct([(c.a.dataflow_cost_usd_median, c.b.dataflow_cost_usd_median) for c in subset]) is not None else None),
    }

  batch = [c for c in comparisons if c.suite == 'batch']
  streaming = [c for c in comparisons if c.suite == 'streaming']
  return {
      'overall': _summarize(comparisons),
      'batch': _summarize(batch),
      'streaming': _summarize(streaming),
  }


def render_markdown_report(
    sha_a: str,
    sha_b: str,
    comparisons: Sequence[BenchmarkComparison],
) -> str:
  """Renders a GitHub-flavored Markdown A/B comparison report."""
  summary = compute_summary(comparisons)
  short_a = sha_a[:10]
  short_b = sha_b[:10]
  lines: List[str] = [
      f'# Dataflow Benchmark Suite Comparison: `{short_a}` vs `{short_b}`',
      '',
      f'- **Baseline (SHA A):** `{sha_a}`',
      f'- **Candidate (SHA B):** `{sha_b}`',
      f'- **Benchmarks compared:** {len(comparisons)}',
      '- Negative delta (`-X%`) means **SHA B improved** (lower vCPU time, faster E2E runtime, or lower Dataflow cost).',
      '',
      '## Executive Summary',
      '',
      '| Scope | Count | Total vCPU-s (A -> B) | vCPU GeoMean Δ | Total E2E s (A -> B) | Runtime GeoMean Δ | Total Cost USD (A -> B) | Cost GeoMean Δ |',
      '| --- | ---: | --- | ---: | --- | ---: | --- | ---: |',
  ]
  for label in ('overall', 'batch', 'streaming'):
    s = summary[label]
    if s['count'] == 0:
      continue
    lines.append(
        f"| {label.capitalize()} | {s['count']} "
        f"| {s['total_vcpu_sec_a']:.1f} -> {s['total_vcpu_sec_b']:.1f} ({_fmt_delta(s['total_vcpu_delta_pct'])}) "
        f"| {_fmt_delta(s['geomean_vcpu_delta_pct'])} "
        f"| {s['total_e2e_runtime_sec_a']:.1f} -> {s['total_e2e_runtime_sec_b']:.1f} ({_fmt_delta(s['total_e2e_runtime_delta_pct'])}) "
        f"| {_fmt_delta(s['geomean_e2e_runtime_delta_pct'])} "
        f"| ${s['total_cost_usd_a']:.4f} -> ${s['total_cost_usd_b']:.4f} ({_fmt_delta(s['total_cost_delta_pct'])}) "
        f"| {_fmt_delta(s['geomean_cost_delta_pct'])} |"
    )

  lines.extend([
      '',
      '## Per-Benchmark Results (vCPU Time, E2E Runtime, Dataflow Cost)',
      '',
      f'| Benchmark | Suite | SDK | vCPU-s ({short_a}) | vCPU-s ({short_b}) | vCPU Δ | E2E s ({short_a}) | E2E s ({short_b}) | E2E Δ | Cost $ ({short_a}) | Cost $ ({short_b}) | Cost Δ |',
      '| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |',
  ])
  for c in comparisons:
    lines.append(
        f'| {c.benchmark_id} | {c.suite} | {c.sdk} '
        f'| {c.a.vcpu_time_sec_median:.1f} | {c.b.vcpu_time_sec_median:.1f} | {_fmt_delta(c.vcpu_delta_pct)} '
        f'| {c.a.e2e_runtime_sec_median:.1f} | {c.b.e2e_runtime_sec_median:.1f} | {_fmt_delta(c.e2e_runtime_delta_pct)} '
        f'| ${c.a.dataflow_cost_usd_median:.4f} | ${c.b.dataflow_cost_usd_median:.4f} | {_fmt_delta(c.cost_delta_pct)} |'
    )
  lines.append('')
  return '\n'.join(lines)


def render_terminal_table(
    sha_a: str,
    sha_b: str,
    comparisons: Sequence[BenchmarkComparison],
) -> str:
  """Renders a fixed-width ASCII summary table for terminal output."""
  short_a = sha_a[:8]
  short_b = sha_b[:8]
  header = (
      f"{'ID':<8} {'Suite':<9} {'SDK':<12} "
      f"{'vCPU-s A':>10} {'vCPU-s B':>10} {'vCPU Δ':>8} "
      f"{'E2E-s A':>9} {'E2E-s B':>9} {'E2E Δ':>8} "
      f"{'Cost$ A':>9} {'Cost$ B':>9} {'Cost Δ':>8}"
  )
  sep = '-' * len(header)
  rows = [
      f'Dataflow Benchmark Comparison: {short_a} (A) vs {short_b} (B)',
      sep,
      header,
      sep,
  ]
  for c in comparisons:
    rows.append(
        f"{c.benchmark_id:<8} {c.suite:<9} {c.sdk:<12} "
        f"{c.a.vcpu_time_sec_median:>10.1f} {c.b.vcpu_time_sec_median:>10.1f} {_fmt_delta(c.vcpu_delta_pct):>8} "
        f"{c.a.e2e_runtime_sec_median:>9.1f} {c.b.e2e_runtime_sec_median:>9.1f} {_fmt_delta(c.e2e_runtime_delta_pct):>8} "
        f"{c.a.dataflow_cost_usd_median:>9.4f} {c.b.dataflow_cost_usd_median:>9.4f} {_fmt_delta(c.cost_delta_pct):>8}"
    )
  rows.append(sep)
  summary = compute_summary(comparisons)['overall']
  if summary['count'] > 0:
    rows.append(
        f"{'TOTAL':<8} {'all':<9} {str(summary['count']) + ' jobs':<12} "
        f"{summary['total_vcpu_sec_a']:>10.1f} {summary['total_vcpu_sec_b']:>10.1f} {_fmt_delta(summary['total_vcpu_delta_pct']):>8} "
        f"{summary['total_e2e_runtime_sec_a']:>9.1f} {summary['total_e2e_runtime_sec_b']:>9.1f} {_fmt_delta(summary['total_e2e_runtime_delta_pct']):>8} "
        f"{summary['total_cost_usd_a']:>9.4f} {summary['total_cost_usd_b']:>9.4f} {_fmt_delta(summary['total_cost_delta_pct']):>8}"
    )
    rows.append(
        f"{'GEOMEAN':<8} {'delta':<9} {'':<12} "
        f"{'':>10} {'':>10} {_fmt_delta(summary['geomean_vcpu_delta_pct']):>8} "
        f"{'':>9} {'':>9} {_fmt_delta(summary['geomean_e2e_runtime_delta_pct']):>8} "
        f"{'':>9} {'':>9} {_fmt_delta(summary['geomean_cost_delta_pct']):>8}"
    )
  return '\n'.join(rows)


def write_comparison_artifacts(
    output_dir: str,
    sha_a: str,
    sha_b: str,
    comparisons: Sequence[BenchmarkComparison],
    raw_runs_a: Sequence[JobRunMetrics],
    raw_runs_b: Sequence[JobRunMetrics],
) -> Dict[str, str]:
  """Writes Markdown, JSON, and CSV comparison reports to output_dir."""
  os.makedirs(output_dir, exist_ok=True)
  md_path = os.path.join(output_dir, 'comparison_report.md')
  json_path = os.path.join(output_dir, 'comparison_results.json')
  csv_path = os.path.join(output_dir, 'comparison_results.csv')

  with open(md_path, 'w', encoding='utf-8') as f:
    f.write(render_markdown_report(sha_a, sha_b, comparisons))

  payload = {
      'sha_a': sha_a,
      'sha_b': sha_b,
      'summary': compute_summary(comparisons),
      'comparisons': [c.to_dict() for c in comparisons],
      'raw_runs_a': [r.to_dict() for r in raw_runs_a],
      'raw_runs_b': [r.to_dict() for r in raw_runs_b],
  }
  with open(json_path, 'w', encoding='utf-8') as f:
    json.dump(payload, f, indent=2)

  fieldnames = [
      'benchmark_id', 'suite', 'sdk', 'sha_a', 'sha_b',
      'vcpu_time_sec_a', 'vcpu_time_sec_b', 'vcpu_delta_pct',
      'e2e_runtime_sec_a', 'e2e_runtime_sec_b', 'e2e_runtime_delta_pct',
      'dataflow_cost_usd_a', 'dataflow_cost_usd_b', 'cost_delta_pct',
  ]
  with open(csv_path, 'w', newline='', encoding='utf-8') as f:
    writer = csv.DictWriter(f, fieldnames=fieldnames)
    writer.writeheader()
    for c in comparisons:
      d = c.to_dict()
      writer.writerow({k: d.get(k) for k in fieldnames})

  return {'markdown': md_path, 'json': json_path, 'csv': csv_path}
