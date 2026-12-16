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

# pytype: skip-file

import collections
import queue
import threading
import weakref
from concurrent.futures import _base


class _WorkItem(object):
  __slots__ = ('_future', '_fn', '_fn_args', '_fn_kwargs')

  def __init__(self, future, fn, args, kwargs):
    self._future = future
    self._fn = fn
    self._fn_args = args
    self._fn_kwargs = kwargs

  def run(self):
    if self._future.set_running_or_notify_cancel():
      # If the future wasn't cancelled, then attempt to execute it.
      try:
        self._future.set_result(self._fn(*self._fn_args, **self._fn_kwargs))
      except BaseException as exc:
        self._future.set_exception(exc)


class _Worker(threading.Thread):
  def __init__(self, idle_worker_queue, work_item):
    super().__init__()
    self._idle_worker_queue = idle_worker_queue
    self._initial_work_item = work_item
    # C-backed SimpleQueue avoids pure-Python threading.Semaphore/Condition
    # waiter lock allocation and notify overhead on every dispatched task.
    self._inbox = queue.SimpleQueue()

  def run(self):
    work_item = self._initial_work_item
    self._initial_work_item = None
    idle_put = self._idle_worker_queue.append
    inbox_get = self._inbox.get
    while work_item is not None:
      if type(work_item) is tuple:
        work_item[0](work_item[1])
      else:
        work_item.run()
      work_item = None
      idle_put(self)
      work_item = inbox_get()

  def assign_work(self, work_item):
    """Assigns the work item and wakes up the thread.

    This method must only be called while the worker is idle.
    """
    self._inbox.put(work_item)

  def shutdown(self):
    """Wakes up this thread with a 'None' work item signalling to shutdown."""
    self._inbox.put(None)


class UnboundedThreadPoolExecutor(_base.Executor):
  def __init__(self):
    # LIFO deque reuses the most recently active (cache-hot) worker thread and
    # trims the oldest idle thread via popleft(), reducing thread wakeups and
    # GIL contention across bursts of short bundles.
    self._idle_worker_queue = collections.deque()
    self._max_idle_threads = 16
    self._workers = weakref.WeakSet()
    self._shutdown = False
    self._lock = threading.Lock()  # Guards access to _workers and _shutdown

  def _dispatch(self, work_item):
    with self._lock:
      if self._shutdown:
        raise RuntimeError(
            'Cannot schedule new tasks after thread pool has been shutdown.')
      try:
        self._idle_worker_queue.pop().assign_work(work_item)

        # If we have more idle threads then the max allowed, shutdown a thread.
        if len(self._idle_worker_queue) > self._max_idle_threads:
          try:
            self._idle_worker_queue.popleft().shutdown()
          except IndexError:
            pass
      except IndexError:
        worker = _Worker(self._idle_worker_queue, work_item)
        worker.daemon = True
        worker.start()
        self._workers.add(worker)

  def execute(self, fn, arg):
    """Fire-and-forget dispatch of ``fn(arg)`` without allocating a Future.

    ``fn`` must handle all exceptions internally (used by hot-path callers such
    as ``SdkHarness`` that never inspect the returned Future).
    """
    self._dispatch((fn, arg))

  def submit(self, fn, *args, **kwargs):
    """Attempts to submit the work item.

    A runtime error is raised if the pool has been shutdown.
    """
    future = _base.Future()
    self._dispatch(_WorkItem(future, fn, args, kwargs))
    return future

  def shutdown(self, wait=True):
    with self._lock:
      if self._shutdown:
        return

      self._shutdown = True

      for worker in self._workers:
        worker.shutdown()

      if wait:
        for worker in self._workers:
          worker.join()


class _SharedUnboundedThreadPoolExecutor(UnboundedThreadPoolExecutor):
  def shutdown(self, wait=True):
    # Prevent shutting down the shared thread pool
    pass


_SHARED_UNBOUNDED_THREAD_POOL_EXECUTOR = _SharedUnboundedThreadPoolExecutor()


def shared_unbounded_instance():
  return _SHARED_UNBOUNDED_THREAD_POOL_EXECUTOR
