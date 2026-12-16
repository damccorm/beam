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

"""State sampler for tracking time spent in execution steps.

The state sampler profiles the time spent in each step of a pipeline.
Operations (defined in executor.py) which are executed as part of a MapTask are
instrumented with context managers provided by StateSampler.scoped_state().
These context managers change the internal state of the StateSampler during each
relevant Operation's .start(), .process() and .finish() methods.  State is
sampled by a raw C thread, not holding the Python Global Interpreter Lock, which
queries the StateSampler's internal state at a defined sampling frequency.  In a
common example, a ReadOperation during its .start() method reads an element and
calls a DoOperation's .process() method, which can call a WriteOperation's
.process() method.  Each element processed causes the current state to
transition between these states of different Operations.  Each time the sampling
thread queries the current state, the time spent since the previous sample is
attributed to that state and accumulated.  Over time, this allows a granular
runtime profile to be produced.
"""
import os
import threading

from apache_beam.utils.counters import CounterName
from apache_beam.metrics.execution cimport MetricsContainer

cimport cython
from cpython cimport pythread
from cpython.ref cimport PyObject
from libc cimport math
from libc.stdint cimport int32_t, int64_t


cdef extern from "Python.h":
  # This typically requires the GIL, but we synchronize the list modifications
  # we use this on via our own lock.
  cdef PyObject* PyList_GET_ITEM(list, Py_ssize_t index) nogil
  cdef Py_ssize_t PyList_GET_SIZE(list) nogil

cdef extern from "crossplatform_unistd.h" nogil:
  void usleep(int)

cdef extern from "crossplatform_time.h" nogil:
  struct timespec:
    long tv_sec  # seconds
    long tv_nsec  # nanoseconds
  int clock_gettime(int clock_id, timespec *result)

cdef inline int64_t get_nsec_time() noexcept nogil:
  """Get current time as nanoseconds since Unix epoch."""
  cdef timespec current_time
  # First argument value of 0 corresponds to CLOCK_REALTIME.
  clock_gettime(0, &current_time)
  return (
      (<int64_t> current_time.tv_sec) * 1000000000 +  # second to nanoseconds
      current_time.tv_nsec)


# Shared daemon sampling thread & active sampler registry.
# Lock ordering (never reversed): _WAKE_COND -> _REGISTRY_LOCK -> sampler.lock.
cdef pythread.PyThread_type_lock _REGISTRY_LOCK = pythread.PyThread_allocate_lock()
cdef list _ACTIVE_SAMPLERS = []
cdef object _WAKE_COND = threading.Condition()
cdef object _THREAD_START_LOCK = threading.Lock()
cdef bint _SAMPLER_THREAD_STARTED = False
# Guarded by _REGISTRY_LOCK; True while _shared_sampler_loop is blocked (or
# about to block) in _WAKE_COND.wait(), so _register_sampler skips acquiring
# _WAKE_COND on every short bundle during active streaming.
cdef bint _SAMPLER_THREAD_SLEEPING = True
# Guarded by _REGISTRY_LOCK; incremented on every _register_sampler so the
# daemon thread enters its 50ms nogil hysteresis loop even when a sub-ms bundle
# finishes and unregisters before the daemon wakes from _WAKE_COND.wait().
cdef int64_t _REGISTER_GEN = 0


def _reset_after_fork():
  global _REGISTRY_LOCK, _ACTIVE_SAMPLERS, _WAKE_COND, _THREAD_START_LOCK
  global _SAMPLER_THREAD_STARTED, _SAMPLER_THREAD_SLEEPING, _REGISTER_GEN
  _REGISTRY_LOCK = pythread.PyThread_allocate_lock()
  _ACTIVE_SAMPLERS = []
  _WAKE_COND = threading.Condition()
  _THREAD_START_LOCK = threading.Lock()
  _SAMPLER_THREAD_STARTED = False
  _SAMPLER_THREAD_SLEEPING = True
  _REGISTER_GEN = 0


if hasattr(os, 'register_at_fork'):
  os.register_at_fork(after_in_child=_reset_after_fork)


cdef inline void _sample_one_nogil(
    PyObject* s_obj, int64_t now, int64_t* min_wait_ns) noexcept nogil:
  cdef int64_t elapsed_nsecs
  cdef int64_t rem_ns
  cdef int64_t* nsecs_ptr
  if now >= (<StateSampler>s_obj)._next_sample_nsecs:
    pythread.PyThread_acquire_lock((<StateSampler>s_obj).lock, pythread.WAIT_LOCK)
    if not (<StateSampler>s_obj).finished:
      elapsed_nsecs = now - (<StateSampler>s_obj)._last_nsecs
      nsecs_ptr = &(<ScopedState>PyList_GET_ITEM(
          (<StateSampler>s_obj).scoped_states_by_index,
          (<StateSampler>s_obj).current_state_index))._nsecs
      nsecs_ptr[0] += elapsed_nsecs
      if (<StateSampler>s_obj)._latest_transition_count != (<StateSampler>s_obj).state_transition_count:
        (<StateSampler>s_obj).time_since_transition = 0
        (<StateSampler>s_obj)._latest_transition_count = (<StateSampler>s_obj).state_transition_count
      (<StateSampler>s_obj).time_since_transition = (
          (<StateSampler>s_obj).time_since_transition + elapsed_nsecs)
      (<StateSampler>s_obj)._last_nsecs = now
      (<StateSampler>s_obj)._current_period_ns = <int64_t>math.fmin(
          (<StateSampler>s_obj)._current_period_ns * (<StateSampler>s_obj)._sampling_period_ratio,
          (<int64_t>(<StateSampler>s_obj)._sampling_period_ms) * 1000000)
      (<StateSampler>s_obj)._next_sample_nsecs = now + (<StateSampler>s_obj)._current_period_ns
    pythread.PyThread_release_lock((<StateSampler>s_obj).lock)
  rem_ns = (<StateSampler>s_obj)._next_sample_nsecs - now
  if rem_ns < min_wait_ns[0]:
    min_wait_ns[0] = rem_ns


def _shared_sampler_loop():
  global _SAMPLER_THREAD_SLEEPING
  cdef list active_list
  cdef Py_ssize_t n, idx
  cdef int64_t now, min_wait_ns, sleep_us, last_gen, cur_gen
  cdef bint should_sleep
  cdef int idle_iters
  last_gen = 0
  while True:
    active_list = _ACTIVE_SAMPLERS
    with _WAKE_COND:
      while True:
        if not pythread.PyThread_acquire_lock(_REGISTRY_LOCK, pythread.NOWAIT_LOCK):
          with nogil:
            pythread.PyThread_acquire_lock(_REGISTRY_LOCK, pythread.WAIT_LOCK)
        cur_gen = _REGISTER_GEN
        should_sleep = (len(active_list) == 0 and cur_gen == last_gen)
        _SAMPLER_THREAD_SLEEPING = should_sleep
        last_gen = cur_gen
        pythread.PyThread_release_lock(_REGISTRY_LOCK)
        if not should_sleep:
          break
        _WAKE_COND.wait()

    idle_iters = 0
    with nogil:
      while True:
        pythread.PyThread_acquire_lock(_REGISTRY_LOCK, pythread.WAIT_LOCK)
        n = PyList_GET_SIZE(active_list)
        cur_gen = _REGISTER_GEN
        if n == 0:
          pythread.PyThread_release_lock(_REGISTRY_LOCK)
          # Brief hysteresis (50ms) before returning to _WAKE_COND.wait() so
          # back-to-back short bundles avoid Condition.notify() + GIL handoffs.
          if cur_gen != last_gen:
            last_gen = cur_gen
            idle_iters = 0
          elif idle_iters >= 25:
            break
          else:
            idle_iters += 1
          usleep(2000)
          continue
        last_gen = cur_gen
        idle_iters = 0
        now = get_nsec_time()
        # Cap sleep to 2ms so newly registered short-period samplers ramp promptly.
        min_wait_ns = 2000000
        for idx in range(n):
          _sample_one_nogil(PyList_GET_ITEM(active_list, idx), now, &min_wait_ns)
        pythread.PyThread_release_lock(_REGISTRY_LOCK)
        if min_wait_ns < 500000:
          sleep_us = 500
        else:
          sleep_us = min_wait_ns // 1000
        usleep(<int>sleep_us)


cdef inline void _ensure_sampler_thread():
  global _SAMPLER_THREAD_STARTED
  if _SAMPLER_THREAD_STARTED:
    return
  with _THREAD_START_LOCK:
    if not _SAMPLER_THREAD_STARTED:
      t = threading.Thread(
          target=_shared_sampler_loop, name='beam-state-sampler', daemon=True)
      t.start()
      _SAMPLER_THREAD_STARTED = True


cdef void _register_sampler(StateSampler s):
  global _SAMPLER_THREAD_SLEEPING, _REGISTER_GEN
  _ensure_sampler_thread()
  cdef bint need_wake = False
  if not pythread.PyThread_acquire_lock(_REGISTRY_LOCK, pythread.NOWAIT_LOCK):
    with nogil:
      pythread.PyThread_acquire_lock(_REGISTRY_LOCK, pythread.WAIT_LOCK)
  try:
    if not s._registered:
      s._active_index = len(_ACTIVE_SAMPLERS)
      _ACTIVE_SAMPLERS.append(s)
      s._registered = True
      _REGISTER_GEN += 1
      if _SAMPLER_THREAD_SLEEPING:
        _SAMPLER_THREAD_SLEEPING = False
        need_wake = True
  finally:
    pythread.PyThread_release_lock(_REGISTRY_LOCK)
  if need_wake:
    with _WAKE_COND:
      _WAKE_COND.notify()


cdef void _unregister_sampler(StateSampler s):
  cdef Py_ssize_t idx, last_idx
  cdef StateSampler last_s
  if not pythread.PyThread_acquire_lock(_REGISTRY_LOCK, pythread.NOWAIT_LOCK):
    with nogil:
      pythread.PyThread_acquire_lock(_REGISTRY_LOCK, pythread.WAIT_LOCK)
  try:
    if s._registered:
      idx = s._active_index
      last_idx = len(_ACTIVE_SAMPLERS) - 1
      if idx != last_idx:
        last_s = <StateSampler>_ACTIVE_SAMPLERS[last_idx]
        _ACTIVE_SAMPLERS[idx] = last_s
        last_s._active_index = idx
      _ACTIVE_SAMPLERS.pop()
      s._registered = False
      s._active_index = -1
  finally:
    pythread.PyThread_release_lock(_REGISTRY_LOCK)


def fill_exec_monitoring_data(
    tuple exec_entries, object out, tuple small_v, bytes zero_v, object enc_int):
  """Cython fast path to populate execution-time monitoring_data entries."""
  cdef Py_ssize_t i, n = len(exec_entries)
  cdef tuple entry
  cdef ScopedState start_st, proc_st, fin_st
  cdef int64_t s_ms, p_ms, f_ms, tot
  for i in range(n):
    entry = <tuple>exec_entries[i]
    start_st = <ScopedState>entry[0]
    proc_st = <ScopedState>entry[1]
    fin_st = <ScopedState>entry[2]
    s_ms = start_st.sampled_msecs_int()
    p_ms = proc_st.sampled_msecs_int()
    f_ms = fin_st.sampled_msecs_int()
    if (s_ms | p_ms | f_ms) == 0:
      out[entry[3]] = zero_v
      out[entry[4]] = zero_v
      out[entry[5]] = zero_v
      out[entry[6]] = zero_v
    else:
      tot = s_ms + p_ms + f_ms
      out[entry[3]] = small_v[s_ms] if 0 <= s_ms < 256 else enc_int(s_ms)
      out[entry[4]] = small_v[p_ms] if 0 <= p_ms < 256 else enc_int(p_ms)
      out[entry[5]] = small_v[f_ms] if 0 <= f_ms < 256 else enc_int(f_ms)
      out[entry[6]] = small_v[tot] if 0 <= tot < 256 else enc_int(tot)


cdef class StateSampler(object):
  """Tracks time spent in states during pipeline execution."""

  def __init__(self,
               sampling_period_ms,
               sampling_period_ms_start=None,
               sampling_period_ratio=1.2):
    self._sampling_period_ms = sampling_period_ms
    # Slowly ramp up to avoid excessive waiting for short stages, as well
    # as more precise information in that case.
    self._sampling_period_ms_start = (
          sampling_period_ms_start or max(1, sampling_period_ms // 100))
    self._sampling_period_ratio = sampling_period_ratio
    self.started = False
    self.finished = False
    self._registered = False
    self._active_index = -1
    self._last_nsecs = 0
    self._next_sample_nsecs = 0
    self._current_period_ns = 0
    self._latest_transition_count = 0

    self.lock = pythread.PyThread_allocate_lock()

    self.current_state_index = 0
    self.time_since_transition = 0
    self.state_transition_count = 0
    unknown_state = ScopedState(self,
                                CounterName('unknown'),
                                None,
                                self.current_state_index,
                                None,
                                None)
    pythread.PyThread_acquire_lock(self.lock, pythread.WAIT_LOCK)
    self.scoped_states_by_index = [unknown_state]
    pythread.PyThread_release_lock(self.lock)

    # Assert that the compiler correctly aligned the current_state field.  This
    # is necessary for reads and writes to this variable to be atomic across
    # threads without additional synchronization.
    # States are referenced via an index rather than, say, a pointer because
    # of better support for 32-bit atomic reads and writes.
    assert (<int64_t> &self.current_state_index) % sizeof(int32_t) == 0, (
        'Address of StateSampler.current_state_index is not word-aligned.')

  def __dealloc__(self):
    pythread.PyThread_free_lock(self.lock)

  def run(self):
    cdef int64_t last_nsecs = get_nsec_time()
    cdef int64_t elapsed_nsecs
    cdef int64_t latest_transition_count = self.state_transition_count
    cdef int64_t sampling_period_us = self._sampling_period_ms_start * 1000
    with nogil:
      while True:
        usleep(<int>sampling_period_us)
        sampling_period_us = <int64_t>math.fmin(
            sampling_period_us * self._sampling_period_ratio,
            self._sampling_period_ms * 1000)
        pythread.PyThread_acquire_lock(self.lock, pythread.WAIT_LOCK)
        try:
          if self.finished:
            break
          elapsed_nsecs = get_nsec_time() - last_nsecs
          # Take an address as we can't create a reference to the scope
          # without the GIL.
          nsecs_ptr = &(<ScopedState>PyList_GET_ITEM(
              self.scoped_states_by_index, self.current_state_index))._nsecs
          nsecs_ptr[0] += elapsed_nsecs
          if latest_transition_count != self.state_transition_count:
            self.time_since_transition = 0
            latest_transition_count = self.state_transition_count
          self.time_since_transition += elapsed_nsecs
          last_nsecs += elapsed_nsecs
        finally:
          pythread.PyThread_release_lock(self.lock)

  def start(self):
    assert not self.started
    cdef int64_t now = get_nsec_time()
    # Sampler is not yet in _ACTIVE_SAMPLERS; _REGISTRY_LOCK in
    # _register_sampler provides the release/acquire barrier before the
    # sampling thread can read these fields.
    self.finished = False
    self._last_nsecs = now
    self._current_period_ns = (<int64_t>self._sampling_period_ms_start) * 1000000
    self._next_sample_nsecs = now + self._current_period_ns
    self._latest_transition_count = self.state_transition_count
    _register_sampler(self)

  def stop(self):
    assert not self.finished
    _unregister_sampler(self)
    # Sampler has been removed from _ACTIVE_SAMPLERS under _REGISTRY_LOCK, so
    # the sampling thread can no longer access it.
    self.finished = True

  def reset(self):
    if self._registered:
      _unregister_sampler(self)
    if self.finished:
      for state in self.scoped_states_by_index:
        (<ScopedState>state)._nsecs = 0
      self.started = self.finished = False
      return
    with nogil:
      pythread.PyThread_acquire_lock(self.lock, pythread.WAIT_LOCK)
    try:
      for state in self.scoped_states_by_index:
        (<ScopedState>state)._nsecs = 0
      self.started = self.finished = False
    finally:
      pythread.PyThread_release_lock(self.lock)

  cpdef ScopedState current_state(self):
    return self.current_state_c()

  cdef inline ScopedState current_state_c(self):
    # Faster than cpdef due to self always being a Python subclass.
    return <ScopedState>self.scoped_states_by_index[self.current_state_index]

  cpdef _scoped_state(self, counter_name, name_context, output_counter,
                      metrics_container):
    """Returns a context manager managing transitions for a given state.
    Args:
     counter_name: A CounterName object with information about the execution
       state.
     output_counter: A Beam Counter to which msecs are committed for reporting.
     metrics_container: A MetricsContainer for the current step.

    Returns:
      A ScopedState for the set of step-state-io_target.
    """
    new_state_index = len(self.scoped_states_by_index)
    scoped_state = ScopedState(self,
                               counter_name,
                               name_context,
                               new_state_index,
                               output_counter,
                               metrics_container)
    # Both scoped_states_by_index and scoped_state.nsecs are accessed
    # by the sampling thread; initialize them under the lock.
    pythread.PyThread_acquire_lock(self.lock, pythread.WAIT_LOCK)
    self.scoped_states_by_index.append(scoped_state)
    scoped_state._nsecs = 0
    pythread.PyThread_release_lock(self.lock)
    return scoped_state

  def update_metric(self, typed_metric_name, value):
    # Each of these is a cdef lookup.
    metrics_container = self.current_state_c().metrics_container
    if metrics_container is not None:
      metrics_container.get_metric_cell(typed_metric_name).update(value)


cdef class ScopedState(object):
  """Context manager class managing transitions for a given sampler state."""

  def __init__(self,
               sampler,
               name,
               step_name_context,
               state_index,
               counter,
               metrics_container):
    self.sampler = sampler
    self.name = name
    self.name_context = step_name_context
    self.state_index = state_index
    self.counter = counter
    self.metrics_container = metrics_container

  @property
  def nsecs(self):
    if self.sampler.finished:
      return self._nsecs
    cdef pythread.PyThread_type_lock lock = self.sampler.lock
    cdef int64_t val
    with nogil:
      pythread.PyThread_acquire_lock(lock, pythread.WAIT_LOCK)
      val = self._nsecs
      pythread.PyThread_release_lock(lock)
    return val

  def sampled_seconds(self):
    return 1e-9 * self.nsecs

  cpdef int64_t sampled_msecs_int(self):
    if self.sampler.finished:
      return self._nsecs // 1000000
    cdef pythread.PyThread_type_lock lock = self.sampler.lock
    cdef int64_t val
    with nogil:
      pythread.PyThread_acquire_lock(lock, pythread.WAIT_LOCK)
      val = self._nsecs
      pythread.PyThread_release_lock(lock)
    return val // 1000000

  def __repr__(self):
    return "ScopedState[%s, %s]" % (self.name, self.nsecs)

  cpdef __enter__(self):
    self.old_state_index = self.sampler.current_state_index
    pythread.PyThread_acquire_lock(self.sampler.lock, pythread.WAIT_LOCK)
    self.sampler.current_state_index = self.state_index
    self.sampler.state_transition_count += 1
    pythread.PyThread_release_lock(self.sampler.lock)

  cpdef __exit__(self, unused_exc_type, unused_exc_value, unused_traceback):
    pythread.PyThread_acquire_lock(self.sampler.lock, pythread.WAIT_LOCK)
    self.sampler.current_state_index = self.old_state_index
    self.sampler.state_transition_count += 1
    pythread.PyThread_release_lock(self.sampler.lock)
