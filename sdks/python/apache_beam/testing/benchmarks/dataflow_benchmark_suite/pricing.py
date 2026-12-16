#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""Dataflow cost model (us-central1) from committed Dataflow v1b3 job metrics.

Pricing constants follow https://cloud.google.com/dataflow/pricing for
us-central1, covering Batch, FlexRS (~40% compute discount), Streaming
(resource-based SECU or volume-based Streaming Engine fallback), Batch Shuffle,
Standard PD, SSD PD, Hyperdisk Balanced, and NVIDIA T4 / L4 / A100 GPUs.
"""

from dataclasses import dataclass
from typing import Dict
from typing import Mapping
from typing import Optional

from .catalog import SchedulingMode
from .catalog import SuiteKind

# Worker compute (us-central1, USD per unit-hour)
VCPU_PER_HR_BATCH = 0.056
VCPU_PER_HR_STREAMING = 0.069
MEM_PER_GIB_HR_BATCH = 0.003557
MEM_PER_GIB_HR_STREAMING = 0.0035557

# FlexRS applies ~40% discount to batch vCPU and memory compute.
FLEXRS_COMPUTE_MULTIPLIER = 0.60

# Storage (us-central1, USD per GB-hour)
PD_STANDARD_PER_GB_HR = 0.000054
PD_SSD_PER_GB_HR = 0.000298
HYPERDISK_BALANCED_PER_GB_HR = 0.000137  # ~$0.10/GB-month / 730 hrs

# Dataflow Shuffle (Batch) & Streaming Engine (Streaming)
SHUFFLE_PER_GIB_BATCH = 0.011
STREAMING_DATA_PER_GIB = 0.018
SECU_PER_UNIT_HR = 0.089

# GPU accelerators (us-central1, USD per GPU-hour)
GPU_RATES_PER_HR: Dict[str, float] = {
    'nvidia-tesla-t4': 0.42,
    'nvidia-l4': 0.672,
    'nvidia-tesla-a100': 3.72,
    'nvidia-a100-80gb': 4.7137,
    'nvidia-tesla-p100': 1.752,
    'nvidia-tesla-v100': 2.976,
    'nvidia-tesla-p4': 0.72,
}


@dataclass(frozen=True)
class CostBreakdown:
  """Detailed Dataflow job cost breakdown in USD."""
  vcpu_cost_usd: float
  memory_cost_usd: float
  disk_cost_usd: float
  shuffle_or_streaming_cost_usd: float
  gpu_cost_usd: float

  @property
  def total_cost_usd(self) -> float:
    return (
        self.vcpu_cost_usd
        + self.memory_cost_usd
        + self.disk_cost_usd
        + self.shuffle_or_streaming_cost_usd
        + self.gpu_cost_usd
    )

  def to_dict(self) -> Dict[str, float]:
    return {
        'vcpu_cost_usd': round(self.vcpu_cost_usd, 6),
        'memory_cost_usd': round(self.memory_cost_usd, 6),
        'disk_cost_usd': round(self.disk_cost_usd, 6),
        'shuffle_or_streaming_cost_usd': round(
            self.shuffle_or_streaming_cost_usd, 6),
        'gpu_cost_usd': round(self.gpu_cost_usd, 6),
        'total_cost_usd': round(self.total_cost_usd, 6),
    }


def calculate_dataflow_cost(
    system_metrics: Mapping[str, float],
    *,
    suite: SuiteKind,
    scheduling_mode: SchedulingMode = SchedulingMode.ON_DEMAND,
    gpu_type: Optional[str] = None,
) -> CostBreakdown:
  """Computes estimated Dataflow USD cost from Dataflow v1b3 system metrics.

  Expected Dataflow v1b3 metric units:
    - TotalVcpuTime: vCPU-seconds
    - TotalMemoryUsage: MiB-seconds (1024 MiB-s = 1 GiB-s)
    - TotalPdUsage / TotalSsdUsage / TotalHyperdiskBalancedUsage: GB-seconds
    - BillableShuffleDataProcessed / TotalShuffleDataProcessed: GiB
    - TotalSeCuUsage: SECU-hours (resource-based Streaming Engine billing)
    - TotalStreamingDataProcessed: GiB (volume-based Streaming Engine fallback)
    - TotalGpuTime: GPU-seconds
  """
  vcpu_hours = float(system_metrics.get('TotalVcpuTime', 0.0)) / 3600.0
  mem_gib_hours = float(system_metrics.get('TotalMemoryUsage', 0.0)) / 1024.0 / 3600.0

  pd_gb_hours = float(system_metrics.get('TotalPdUsage', 0.0)) / 3600.0
  ssd_gb_hours = float(system_metrics.get('TotalSsdUsage', 0.0)) / 3600.0
  hyperdisk_gb_hours = float(
      system_metrics.get('TotalHyperdiskBalancedUsage', 0.0)) / 3600.0

  if suite == SuiteKind.STREAMING:
    vcpu_cost = vcpu_hours * VCPU_PER_HR_STREAMING
    mem_cost = mem_gib_hours * MEM_PER_GIB_HR_STREAMING
    secu_hours = float(system_metrics.get('TotalSeCuUsage', 0.0))
    if secu_hours > 0.0:
      # Resource-based Streaming Engine billing replaces volume-based billing.
      shuffle_streaming_cost = secu_hours * SECU_PER_UNIT_HR
    else:
      streaming_gib = float(
          system_metrics.get('TotalStreamingDataProcessed', 0.0))
      shuffle_streaming_cost = streaming_gib * STREAMING_DATA_PER_GIB
  else:
    compute_mult = (
        FLEXRS_COMPUTE_MULTIPLIER
        if scheduling_mode == SchedulingMode.FLEXRS
        else 1.0)
    vcpu_cost = vcpu_hours * VCPU_PER_HR_BATCH * compute_mult
    mem_cost = mem_gib_hours * MEM_PER_GIB_HR_BATCH * compute_mult
    billable_shuffle = system_metrics.get('BillableShuffleDataProcessed')
    if billable_shuffle is None:
      billable_shuffle = system_metrics.get('TotalShuffleDataProcessed', 0.0)
    shuffle_streaming_cost = float(billable_shuffle) * SHUFFLE_PER_GIB_BATCH

  disk_cost = (
      pd_gb_hours * PD_STANDARD_PER_GB_HR
      + ssd_gb_hours * PD_SSD_PER_GB_HR
      + hyperdisk_gb_hours * HYPERDISK_BALANCED_PER_GB_HR
  )

  gpu_cost = 0.0
  gpu_seconds = float(system_metrics.get('TotalGpuTime', 0.0))
  if gpu_seconds > 0.0 and gpu_type:
    rate = GPU_RATES_PER_HR.get(gpu_type.lower(), 0.0)
    gpu_cost = (gpu_seconds / 3600.0) * rate

  return CostBreakdown(
      vcpu_cost_usd=vcpu_cost,
      memory_cost_usd=mem_cost,
      disk_cost_usd=disk_cost,
      shuffle_or_streaming_cost_usd=shuffle_streaming_cost,
      gpu_cost_usd=gpu_cost,
  )
