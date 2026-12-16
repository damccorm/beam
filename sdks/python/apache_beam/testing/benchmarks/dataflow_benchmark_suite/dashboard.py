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
"""Live local HTTP dashboard for watching Dataflow A/B benchmark results stream in."""

import argparse
from http.server import BaseHTTPRequestHandler
from http.server import ThreadingHTTPServer
import json
import logging
import os
import threading
from typing import Any
from typing import Dict
from typing import Optional

LOG = logging.getLogger(__name__)

DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Dataflow Benchmark Suite — Live A/B Dashboard</title>
  <style>
    :root {
      --bg: #0f172a;
      --surface: #1e293b;
      --surface-2: #273449;
      --border: #334155;
      --text: #f1f5f9;
      --muted: #94a3b8;
      --accent: #38bdf8;
      --green: #22c55e;
      --green-bg: rgba(34, 197, 94, 0.14);
      --red: #f87171;
      --red-bg: rgba(248, 113, 113, 0.14);
      --amber: #fbbf24;
      --amber-bg: rgba(251, 191, 36, 0.14);
      --blue-bg: rgba(56, 189, 248, 0.16);
      --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      --sans: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: var(--sans);
      background: var(--bg);
      color: var(--text);
      line-height: 1.45;
    }
    header {
      background: linear-gradient(135deg, #0f172a 0%, #1e293b 100%);
      border-bottom: 1px solid var(--border);
      padding: 18px 24px;
      position: sticky;
      top: 0;
      z-index: 20;
    }
    .header-top {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
    }
    h1 { margin: 0; font-size: 20px; font-weight: 700; letter-spacing: -0.01em; }
    .sha-bar {
      display: flex;
      flex-wrap: wrap;
      gap: 10px;
      margin-top: 8px;
      font-size: 13px;
      color: var(--muted);
    }
    .sha-chip {
      background: var(--surface-2);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 3px 9px;
      font-family: var(--mono);
      color: var(--text);
    }
    .phase-badge {
      display: inline-flex;
      align-items: center;
      gap: 7px;
      padding: 5px 12px;
      border-radius: 999px;
      font-size: 12px;
      font-weight: 600;
      background: var(--blue-bg);
      color: var(--accent);
      border: 1px solid rgba(56, 189, 248, 0.35);
    }
    .phase-badge.done {
      background: var(--green-bg);
      color: var(--green);
      border-color: rgba(34, 197, 94, 0.35);
    }
    .pulse {
      width: 8px;
      height: 8px;
      border-radius: 50%;
      background: currentColor;
      animation: pulse 1.5s infinite;
    }
    @keyframes pulse {
      0%, 100% { opacity: 1; transform: scale(1); }
      50% { opacity: 0.35; transform: scale(0.8); }
    }
    main { padding: 20px 24px 48px; max-width: 1680px; margin: 0 auto; }
    .progress-wrap {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 14px 18px;
      margin-bottom: 18px;
    }
    .progress-meta {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      gap: 12px;
      font-size: 13px;
      margin-bottom: 8px;
    }
    .progress-bar {
      height: 10px;
      background: #0b1220;
      border-radius: 999px;
      overflow: hidden;
      display: flex;
    }
    .seg-done { background: var(--green); transition: width 0.4s; }
    .seg-run { background: var(--accent); transition: width 0.4s; }
    .seg-fail { background: var(--red); transition: width 0.4s; }
    .kpi-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
      gap: 14px;
      margin-bottom: 18px;
    }
    .kpi {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 14px 16px;
    }
    .kpi-label { font-size: 12px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; }
    .kpi-val { font-size: 26px; font-weight: 700; font-family: var(--mono); margin: 4px 0 2px; }
    .kpi-sub { font-size: 12px; color: var(--muted); font-family: var(--mono); }
    .good { color: var(--green); }
    .bad { color: var(--red); }
    .neutral { color: var(--text); }
    .highlights {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(320px, 1fr));
      gap: 14px;
      margin-bottom: 18px;
    }
    .card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 14px 16px;
    }
    .card h2 { margin: 0 0 10px; font-size: 14px; font-weight: 600; color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; }
    .hl-row {
      display: flex;
      justify-content: space-between;
      align-items: center;
      padding: 5px 0;
      border-bottom: 1px solid rgba(51, 65, 85, 0.5);
      font-size: 13px;
    }
    .hl-row:last-child { border-bottom: none; }
    .controls {
      display: flex;
      flex-wrap: wrap;
      gap: 10px;
      align-items: center;
      margin-bottom: 14px;
    }
    input, select, button {
      background: var(--surface);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 7px;
      padding: 7px 11px;
      font-size: 13px;
    }
    input { min-width: 240px; }
    button { cursor: pointer; font-weight: 500; }
    button:hover { border-color: var(--accent); }
    .table-wrap {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 10px;
      overflow-x: auto;
    }
    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th, td { padding: 9px 11px; text-align: left; border-bottom: 1px solid rgba(51, 65, 85, 0.65); white-space: nowrap; }
    th {
      background: #162033;
      color: var(--muted);
      font-weight: 600;
      font-size: 11px;
      text-transform: uppercase;
      letter-spacing: 0.04em;
      cursor: pointer;
      user-select: none;
      position: sticky;
      top: 0;
    }
    th:hover { color: var(--text); }
    tr:hover td { background: rgba(56, 189, 248, 0.04); }
    .num { text-align: right; font-family: var(--mono); }
    .pill {
      display: inline-block;
      padding: 2px 8px;
      border-radius: 999px;
      font-size: 11px;
      font-weight: 600;
      font-family: var(--mono);
    }
    .pill-done { background: var(--green-bg); color: var(--green); }
    .pill-running { background: var(--blue-bg); color: var(--accent); }
    .pill-failed { background: var(--red-bg); color: var(--red); }
    .pill-queued { background: rgba(148, 163, 184, 0.14); color: var(--muted); }
    .pill-warn { background: var(--amber-bg); color: var(--amber); }
    .delta {
      display: inline-block;
      padding: 2px 7px;
      border-radius: 5px;
      font-family: var(--mono);
      font-weight: 600;
      font-size: 12px;
    }
    .delta-good { background: var(--green-bg); color: var(--green); }
    .delta-bad { background: var(--red-bg); color: var(--red); }
    .delta-flat { background: rgba(148, 163, 184, 0.12); color: var(--muted); }
    a { color: var(--accent); text-decoration: none; }
    a:hover { text-decoration: underline; }
    .topo-cell { max-width: 280px; overflow: hidden; text-overflow: ellipsis; color: var(--muted); font-size: 12px; }
    .err-msg { color: var(--red); font-size: 11px; max-width: 340px; white-space: normal; font-family: var(--mono); margin-top: 3px; }
    .log-box {
      margin-top: 18px;
      background: #0b1220;
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 12px 16px;
      max-height: 260px;
      overflow-y: auto;
      font-family: var(--mono);
      font-size: 12px;
      color: var(--muted);
    }
    .log-line { padding: 2px 0; border-bottom: 1px solid rgba(51, 65, 85, 0.25); }
    .log-ts { color: #64748b; margin-right: 8px; }
  </style>
</head>
<body>
  <header>
    <div class="header-top">
      <div>
        <h1>Dataflow Performance Benchmark Suite — Live A/B Comparison</h1>
        <div class="sha-bar" id="shaBar">Loading state...</div>
      </div>
      <div style="display:flex;align-items:center;gap:10px;">
        <span class="phase-badge" id="phaseBadge"><span class="pulse"></span><span id="phaseText">CONNECTING</span></span>
        <button id="refreshBtn" onclick="fetchState()">Refresh</button>
        <button id="pauseBtn" onclick="togglePause()">Pause Auto-Refresh</button>
      </div>
    </div>
  </header>

  <main>
    <div class="progress-wrap">
      <div class="progress-meta">
        <div id="progressText">0 / 102 benchmarks completed</div>
        <div id="batchText" style="color:var(--muted);font-family:var(--mono);"></div>
      </div>
      <div class="progress-bar">
        <div class="seg-done" id="segDone" style="width:0%"></div>
        <div class="seg-run" id="segRun" style="width:0%"></div>
        <div class="seg-fail" id="segFail" style="width:0%"></div>
      </div>
    </div>

    <div class="kpi-grid">
      <div class="kpi">
        <div class="kpi-label">vCPU Time Geomean Δ (B vs A)</div>
        <div class="kpi-val neutral" id="kpiVcpu">—</div>
        <div class="kpi-sub" id="kpiVcpuSub">Waiting for paired completions</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">E2E Runtime Geomean Δ (B vs A)</div>
        <div class="kpi-val neutral" id="kpiE2e">—</div>
        <div class="kpi-sub" id="kpiE2eSub">Median across completed pairs</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">Dataflow Cost Geomean Δ (B vs A)</div>
        <div class="kpi-val neutral" id="kpiCost">—</div>
        <div class="kpi-sub" id="kpiCostSub">Total A vs B: —</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">Benchmark Progress</div>
        <div class="kpi-val neutral" id="kpiCounts">0 / 0</div>
        <div class="kpi-sub" id="kpiCountsSub">Running: 0 | Failed: 0 | Queued: 0</div>
      </div>
    </div>

    <div class="highlights">
      <div class="card">
        <h2>Biggest vCPU Improvements (SHA B faster)</h2>
        <div id="topImprovements"><span style="color:var(--muted);font-size:13px;">No completed pairs yet.</span></div>
      </div>
      <div class="card">
        <h2>Biggest vCPU Regressions (SHA B slower)</h2>
        <div id="topRegressions"><span style="color:var(--muted);font-size:13px;">No completed pairs yet.</span></div>
      </div>
    </div>

    <div class="controls">
      <input id="searchBox" type="text" placeholder="Filter by ID, topology, connector..." oninput="render()" />
      <select id="suiteFilter" onchange="render()">
        <option value="all">All Suites</option>
        <option value="batch">Batch</option>
        <option value="streaming">Streaming</option>
      </select>
      <select id="sdkFilter" onchange="render()">
        <option value="all">All SDKs</option>
        <option value="java">Java</option>
        <option value="python">Python</option>
        <option value="python_xlang_java">Python XLang</option>
      </select>
      <select id="statusFilter" onchange="render()">
        <option value="all">All Statuses</option>
        <option value="DONE">Completed</option>
        <option value="RUNNING">Running / Submitting</option>
        <option value="FAILED">Failed / Partial</option>
        <option value="QUEUED">Queued</option>
      </select>
      <span id="visibleCount" style="color:var(--muted);font-size:12px;margin-left:auto;"></span>
    </div>

    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th onclick="setSort('id')">Benchmark</th>
            <th onclick="setSort('suite')">Suite / SDK</th>
            <th>Topology &amp; Connectors</th>
            <th onclick="setSort('status')">Status</th>
            <th class="num" onclick="setSort('vcpu_a')">vCPU-s (A → B)</th>
            <th class="num" onclick="setSort('vcpu_delta')">vCPU Δ%</th>
            <th class="num" onclick="setSort('e2e_a')">E2E-s (A → B)</th>
            <th class="num" onclick="setSort('e2e_delta')">E2E Δ%</th>
            <th class="num" onclick="setSort('cost_a')">Cost $ (A → B)</th>
            <th class="num" onclick="setSort('cost_delta')">Cost Δ%</th>
            <th>Dataflow Jobs</th>
          </tr>
        </thead>
        <tbody id="benchBody"></tbody>
      </table>
    </div>

    <div class="log-box" id="logBox"></div>
  </main>

  <script>
    let STATE = null;
    let PAUSED = false;
    let SORT_KEY = 'order';
    let SORT_ASC = true;

    function fmtDelta(v) {
      if (v === null || v === undefined || Number.isNaN(v)) return '<span class="delta delta-flat">—</span>';
      const sign = v > 0 ? '+' : '';
      const cls = v <= -2.0 ? 'delta-good' : (v >= 2.0 ? 'delta-bad' : 'delta-flat');
      return `<span class="delta ${cls}">${sign}${v.toFixed(1)}%</span>`;
    }
    function fmtNum(v, dec=1) {
      if (v === null || v === undefined) return '—';
      return Number(v).toFixed(dec);
    }
    function esc(s) {
      return String(s || '').replace(/[&<>"']/g, m => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[m]));
    }
    function setSort(k) {
      if (SORT_KEY === k) { SORT_ASC = !SORT_ASC; } else { SORT_KEY = k; SORT_ASC = true; }
      render();
    }
    function togglePause() {
      PAUSED = !PAUSED;
      document.getElementById('pauseBtn').textContent = PAUSED ? 'Resume Auto-Refresh' : 'Pause Auto-Refresh';
    }
    function statusPill(st) {
      const s = (st || 'QUEUED').toUpperCase();
      if (s === 'DONE') return '<span class="pill pill-done">DONE</span>';
      if (s === 'RUNNING' || s === 'SUBMITTING') return `<span class="pill pill-running">${s}</span>`;
      if (s === 'FAILED') return '<span class="pill pill-failed">FAILED</span>';
      if (s === 'PARTIAL') return '<span class="pill pill-warn">PARTIAL</span>';
      return `<span class="pill pill-queued">${s}</span>`;
    }
    function render() {
      if (!STATE) return;
      const meta = STATE.meta || {};
      const items = Object.values(STATE.benchmarks || {});
      items.sort((a, b) => (a.order || 0) - (b.order || 0));

      document.getElementById('shaBar').innerHTML =
        `<span><b>SHA A:</b> <span class="sha-chip">${esc(meta.label_a || 'A')} (${esc((meta.sha_a||'').slice(0,10))})</span></span>` +
        `<span><b>SHA B:</b> <span class="sha-chip">${esc(meta.label_b || 'B')} (${esc((meta.sha_b||'').slice(0,10))})</span></span>` +
        `<span><b>Scale:</b> <span class="sha-chip">${esc(meta.scale || 'small')}</span></span>` +
        `<span><b>Project:</b> <span class="sha-chip">${esc(meta.project || '')} / ${esc(meta.region || '')}</span></span>` +
        `<span>Updated: ${esc(STATE.updated_at || '')}</span>`;

      const phase = STATE.phase || 'INITIALIZING';
      const badge = document.getElementById('phaseBadge');
      badge.className = phase === 'COMPLETED' ? 'phase-badge done' : 'phase-badge';
      document.getElementById('phaseText').textContent = phase;

      const total = items.length;
      const done = items.filter(x => x.status === 'DONE').length;
      const running = items.filter(x => x.status === 'RUNNING' || x.status === 'SUBMITTING').length;
      const failed = items.filter(x => x.status === 'FAILED' || x.status === 'PARTIAL').length;
      const queued = total - done - running - failed;

      document.getElementById('progressText').textContent =
        `${done} / ${total} completed (${running} running, ${failed} failed/partial, ${queued} queued)`;
      document.getElementById('batchText').textContent = STATE.batch_status || '';
      document.getElementById('segDone').style.width = total ? `${(done/total)*100}%` : '0%';
      document.getElementById('segRun').style.width = total ? `${(running/total)*100}%` : '0%';
      document.getElementById('segFail').style.width = total ? `${(failed/total)*100}%` : '0%';

      const sum = STATE.summary || {};
      const setKpi = (elId, val) => {
        const el = document.getElementById(elId);
        if (val === null || val === undefined) { el.textContent = '—'; el.className = 'kpi-val neutral'; return; }
        el.textContent = `${val > 0 ? '+' : ''}${val.toFixed(2)}%`;
        el.className = 'kpi-val ' + (val <= -1 ? 'good' : (val >= 1 ? 'bad' : 'neutral'));
      };
      setKpi('kpiVcpu', sum.geomean_vcpu_delta_pct);
      setKpi('kpiE2e', sum.geomean_e2e_delta_pct);
      setKpi('kpiCost', sum.geomean_cost_delta_pct);
      document.getElementById('kpiVcpuSub').textContent =
        `Total vCPU-hrs: ${fmtNum((sum.total_vcpu_sec_a||0)/3600, 2)}h → ${fmtNum((sum.total_vcpu_sec_b||0)/3600, 2)}h (${sum.paired_count||0} pairs)`;
      document.getElementById('kpiE2eSub').textContent =
        `Across ${sum.paired_count||0} completed A/B pairs`;
      document.getElementById('kpiCostSub').textContent =
        `Total Est. Cost: $${fmtNum(sum.total_cost_a||0, 2)} → $${fmtNum(sum.total_cost_b||0, 2)}`;
      document.getElementById('kpiCounts').textContent = `${done} / ${total}`;
      document.getElementById('kpiCountsSub').textContent =
        `Running: ${running} | Failed/Partial: ${failed} | Queued: ${queued}`;

      const paired = items.filter(x => x.status === 'DONE' && x.vcpu_delta_pct !== null && x.vcpu_delta_pct !== undefined);
      const best = [...paired].sort((a,b) => a.vcpu_delta_pct - b.vcpu_delta_pct).slice(0, 5);
      const worst = [...paired].sort((a,b) => b.vcpu_delta_pct - a.vcpu_delta_pct).filter(x => x.vcpu_delta_pct > 0).slice(0, 5);
      const renderHl = (arr, emptyMsg) => arr.length ? arr.map(x =>
        `<div class="hl-row"><span><b>${esc(x.id)}</b> <span style="color:var(--muted)">(${esc(x.sdk)})</span></span>` +
        `<span>vCPU ${fmtDelta(x.vcpu_delta_pct)} · Cost ${fmtDelta(x.cost_delta_pct)}</span></div>`
      ).join('') : `<span style="color:var(--muted);font-size:13px;">${emptyMsg}</span>`;
      document.getElementById('topImprovements').innerHTML = renderHl(best, 'Waiting for completed pairs...');
      document.getElementById('topRegressions').innerHTML = renderHl(worst, 'No vCPU regressions recorded.');

      const q = document.getElementById('searchBox').value.trim().toLowerCase();
      const sf = document.getElementById('suiteFilter').value;
      const sdkf = document.getElementById('sdkFilter').value;
      const stf = document.getElementById('statusFilter').value;

      let filtered = items.filter(x => {
        if (sf !== 'all' && x.suite !== sf) return false;
        if (sdkf !== 'all' && x.sdk !== sdkf) return false;
        if (stf !== 'all') {
          if (stf === 'RUNNING' && !(x.status === 'RUNNING' || x.status === 'SUBMITTING')) return false;
          else if (stf === 'FAILED' && !(x.status === 'FAILED' || x.status === 'PARTIAL')) return false;
          else if (stf !== 'RUNNING' && stf !== 'FAILED' && x.status !== stf) return false;
        }
        if (q) {
          const blob = `${x.id} ${x.topology} ${x.topology_name} ${x.connectors} ${x.sdk} ${x.suite}`.toLowerCase();
          if (!blob.includes(q)) return false;
        }
        return true;
      });

      const keyFn = {
        order: x => x.order || 0,
        id: x => x.id,
        suite: x => `${x.suite}_${x.sdk}_${x.order}`,
        status: x => x.status,
        vcpu_a: x => x.vcpu_sec_a ?? 1e18,
        vcpu_delta: x => x.vcpu_delta_pct ?? 1e18,
        e2e_a: x => x.e2e_sec_a ?? 1e18,
        e2e_delta: x => x.e2e_delta_pct ?? 1e18,
        cost_a: x => x.cost_usd_a ?? 1e18,
        cost_delta: x => x.cost_delta_pct ?? 1e18,
      }[SORT_KEY] || (x => x.order || 0);

      filtered.sort((a, b) => {
        const va = keyFn(a), vb = keyFn(b);
        if (va < vb) return SORT_ASC ? -1 : 1;
        if (va > vb) return SORT_ASC ? 1 : -1;
        return 0;
      });

      document.getElementById('visibleCount').textContent = `Showing ${filtered.length} of ${total} benchmarks`;
      document.getElementById('benchBody').innerHTML = filtered.map(x => {
        const links = [];
        if (x.console_url_a) links.push(`<a href="${esc(x.console_url_a)}" target="_blank">Job A (${esc(x.state_a||'')})</a>`);
        else if (x.state_a) links.push(`<span style="color:var(--muted)">A: ${esc(x.state_a)}</span>`);
        if (x.console_url_b) links.push(`<a href="${esc(x.console_url_b)}" target="_blank">Job B (${esc(x.state_b||'')})</a>`);
        else if (x.state_b) links.push(`<span style="color:var(--muted)">B: ${esc(x.state_b)}</span>`);
        const errHtml = x.error ? `<div class="err-msg">${esc(x.error)}</div>` : '';
        return `<tr>
          <td><b>${esc(x.id)}</b></td>
          <td>${esc(x.suite)} / <span style="color:var(--muted)">${esc(x.sdk)}</span></td>
          <td class="topo-cell" title="${esc(x.topology_name)} | ${esc(x.connectors)}">${esc(x.topology_name)}<br/><span style="opacity:0.75">${esc(x.connectors)}</span>${errHtml}</td>
          <td>${statusPill(x.status)}</td>
          <td class="num">${fmtNum(x.vcpu_sec_a, 1)} → ${fmtNum(x.vcpu_sec_b, 1)}</td>
          <td class="num">${fmtDelta(x.vcpu_delta_pct)}</td>
          <td class="num">${fmtNum(x.e2e_sec_a, 1)} → ${fmtNum(x.e2e_sec_b, 1)}</td>
          <td class="num">${fmtDelta(x.e2e_delta_pct)}</td>
          <td class="num">$${fmtNum(x.cost_usd_a, 4)} → $${fmtNum(x.cost_usd_b, 4)}</td>
          <td class="num">${fmtDelta(x.cost_delta_pct)}</td>
          <td>${links.join(' &nbsp;|&nbsp; ') || '<span style="color:var(--muted)">—</span>'}</td>
        </tr>`;
      }).join('');

      const events = (STATE.events || []).slice(-60).reverse();
      document.getElementById('logBox').innerHTML = events.map(e =>
        `<div class="log-line"><span class="log-ts">${esc(e.ts)}</span>${esc(e.msg)}</div>`
      ).join('') || '<div class="log-line">Waiting for benchmark activity...</div>';
    }

    async function fetchState() {
      try {
        const res = await fetch('/api/state?_=' + Date.now());
        if (!res.ok) return;
        STATE = await res.json();
        render();
      } catch (e) {
        console.error(e);
      }
    }

    fetchState();
    setInterval(() => { if (!PAUSED) fetchState(); }, 5000);
  </script>
</body>
</html>
"""


def _read_state(state_file: str) -> Dict[str, Any]:
  if not os.path.exists(state_file):
    return {
        'phase': 'WAITING_FOR_STATE',
        'updated_at': '',
        'meta': {},
        'benchmarks': {},
        'summary': {},
        'events': [],
    }
  try:
    with open(state_file, 'r', encoding='utf-8') as f:
      return json.load(f)
  except Exception as exc:
    return {
        'phase': 'READING_STATE',
        'updated_at': '',
        'meta': {},
        'benchmarks': {},
        'summary': {},
        'events': [{'ts': '', 'msg': f'Transient read retry: {exc}'}],
    }


def make_handler(state_file: str):
  class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
      return

    def do_GET(self):
      path = self.path.split('?', 1)[0]
      if path in ('/', '/index.html'):
        body = DASHBOARD_HTML.encode('utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'text/html; charset=utf-8')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
      elif path == '/api/state':
        body = json.dumps(_read_state(state_file)).encode('utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
      else:
        self.send_response(404)
        self.end_headers()

  return DashboardHandler


def start_dashboard_background(
    state_file: str,
    *,
    host: str = '0.0.0.0',
    port: int = 8787,
) -> ThreadingHTTPServer:
  """Starts the live dashboard HTTP server in a background daemon thread."""
  server = ThreadingHTTPServer((host, port), make_handler(state_file))
  t = threading.Thread(target=server.serve_forever, daemon=True)
  t.start()
  LOG.info('Live benchmark dashboard serving on http://%s:%d (state=%s)', host, port, state_file)
  return server


def main(argv=None) -> int:
  parser = argparse.ArgumentParser(description='Serve live Dataflow benchmark A/B dashboard')
  parser.add_argument('--state-file', required=True, help='Path to live_state.json written by runner.py')
  parser.add_argument('--host', default='0.0.0.0')
  parser.add_argument('--port', type=int, default=8787)
  args = parser.parse_args(argv)

  logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
  server = ThreadingHTTPServer((args.host, args.port), make_handler(args.state_file))
  LOG.info('Serving Dataflow benchmark dashboard at http://%s:%d', args.host, args.port)
  try:
    server.serve_forever()
  except KeyboardInterrupt:
    pass
  finally:
    server.server_close()
  return 0


if __name__ == '__main__':
  raise SystemExit(main())
