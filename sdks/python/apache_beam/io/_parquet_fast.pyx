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

# cython: language_level=3, boundscheck=False, wraparound=False, cdivision=True

"""Cython fast paths for PyArrow <-> Python dict conversion in ParquetIO / BigQueryIO.

1. ``timestamp_array_to_pylist(arr)`` converts a PyArrow timestamp[s|ms|us]
   Array or ChunkedArray directly into a Python ``list[datetime]`` from raw
   int64 C buffers using O(1) civil-calendar math and CPython's ``datetime_new``
   C API (~8-10x faster than ``pa.Array.to_pylist()`` on timestamp columns).
2. ``extract_columns_from_dicts(rows, interned_names)`` transposes a list of
   Python dicts into per-column lists in a single C loop.
3. ``arrow_batch_to_dicts(batch, start=0, count=-1)`` decodes a PyArrow
   ``RecordBatch`` directly from raw Arrow C buffers into ``list[dict]`` in one
   single row-major pass without allocating intermediate column lists or calling
   Python dict-maker functions per row.
4. ``dicts_to_arrow_record_batch(rows, schema)`` encodes a ``list[dict]``
   directly into raw Arrow C buffers and builds a ``pa.RecordBatch`` via
   zero-copy ``pa.Array.from_buffers(...)`` with per-column fallback for
   unsupported types or non-conforming values.
"""

import datetime as _py_datetime
import sys as _sys

import pyarrow as pa

from cpython.buffer cimport Py_buffer, PyBUF_SIMPLE, PyObject_GetBuffer, PyBuffer_Release
from cpython.bytes cimport PyBytes_AS_STRING, PyBytes_CheckExact, PyBytes_FromStringAndSize, PyBytes_GET_SIZE
from cpython.datetime cimport (
    PyDateTime_CheckExact,
    PyDateTime_DATE_GET_HOUR,
    PyDateTime_DATE_GET_MICROSECOND,
    PyDateTime_DATE_GET_MINUTE,
    PyDateTime_DATE_GET_SECOND,
    PyDateTime_GET_DAY,
    PyDateTime_GET_MONTH,
    PyDateTime_GET_YEAR,
    date_new,
    datetime_new,
    import_datetime,
)
from cpython.dict cimport PyDict_CheckExact, PyDict_GetItemWithError, PyDict_SetItem
from cpython.float cimport PyFloat_AS_DOUBLE, PyFloat_CheckExact, PyFloat_FromDouble
from cpython.list cimport PyList_CheckExact, PyList_GET_ITEM, PyList_GET_SIZE, PyList_New, PyList_SET_ITEM
from cpython.long cimport PyLong_AsDouble, PyLong_CheckExact, PyLong_FromLongLong, PyLong_FromUnsignedLongLong
from cpython.ref cimport Py_INCREF, PyObject
from cpython.unicode cimport PyUnicode_CheckExact, PyUnicode_DecodeUTF8
from libc.stdint cimport int8_t, int16_t, int32_t, int64_t, uint8_t, uint16_t, uint32_t, uint64_t
from libc.string cimport memcmp, memcpy, memset

import_datetime()

cdef extern from "Python.h":
  PyObject* PyErr_Occurred()
  void PyErr_Clear()
  dict _PyDict_NewPresized(Py_ssize_t minused)
  const char* PyUnicode_AsUTF8AndSize(object unicode, Py_ssize_t *size) except NULL
  const char* _PyUnicode_AsUTF8AndSize_NoExc "PyUnicode_AsUTF8AndSize" (object unicode, Py_ssize_t *size)
  double _PyLong_AsDouble_NoExc "PyLong_AsDouble" (object pylong)
  long long PyLong_AsLongLongAndOverflow(object pylong, int *overflow) except? -1
  bytearray PyByteArray_FromStringAndSize(const char *string, Py_ssize_t len)
  char* PyByteArray_AS_STRING(bytearray ba)
  int PyByteArray_Resize(bytearray ba, Py_ssize_t len) except -1

cdef object _EPOCH_NAIVE = _py_datetime.datetime(1970, 1, 1)
cdef object _TIMEDELTA = _py_datetime.timedelta
cdef object _UTC = _py_datetime.timezone.utc
cdef dict _UTC_ZONE_CACHE = {}

try:
  import zoneinfo as _zoneinfo
  _UTC_ZONE_CACHE['UTC'] = _zoneinfo.ZoneInfo('UTC')
  _UTC_ZONE_CACHE['Etc/UTC'] = _zoneinfo.ZoneInfo('Etc/UTC')
except Exception:
  _zoneinfo = None

cdef object _ZI_UTC = _UTC_ZONE_CACHE.get('UTC')
cdef object _ZI_ETC_UTC = _UTC_ZONE_CACHE.get('Etc/UTC')

# Column node kinds for arrow_batch_to_dicts
cdef int _K_INT64 = 0
cdef int _K_INT32 = 1
cdef int _K_INT16 = 2
cdef int _K_INT8 = 3
cdef int _K_UINT64 = 4
cdef int _K_UINT32 = 5
cdef int _K_UINT16 = 6
cdef int _K_UINT8 = 7
cdef int _K_FLOAT64 = 8
cdef int _K_FLOAT32 = 9
cdef int _K_BOOL = 10
cdef int _K_STRING = 11
cdef int _K_LARGE_STRING = 12
cdef int _K_BINARY = 13
cdef int _K_LARGE_BINARY = 14
cdef int _K_TS_US = 15
cdef int _K_TS_MS = 16
cdef int _K_TS_S = 17
cdef int _K_DATE32 = 18
cdef int _K_LIST = 19
cdef int _K_LARGE_LIST = 20
cdef int _K_STRUCT = 21
cdef int _K_FALLBACK = 99


cdef inline void _civil_from_days(
    int64_t z, int *out_y, int *out_m, int *out_d) noexcept nogil:
  cdef int64_t zz = z + 719468
  cdef int64_t era = (zz if zz >= 0 else zz - 146096) // 146097
  cdef int64_t doe = zz - era * 146097
  cdef int64_t yoe = (doe - doe // 1460 + doe // 36524 - doe // 146096) // 365
  cdef int64_t y = yoe + era * 400
  cdef int64_t doy = doe - (365 * yoe + yoe // 4 - yoe // 100)
  cdef int64_t mp = (5 * doy + 2) // 153
  cdef int64_t d = doy - (153 * mp + 2) // 5 + 1
  cdef int64_t m = mp + (3 if mp < 10 else -9)
  if m <= 2:
    y += 1
  out_y[0] = <int>y
  out_m[0] = <int>m
  out_d[0] = <int>d


cdef inline int64_t _days_from_civil(int y, int m, int d) noexcept nogil:
  if m <= 2:
    y -= 1
  cdef int64_t era = (y if y >= 0 else y - 399) // 400
  cdef int64_t yoe = y - era * 400
  cdef int64_t doy = (153 * (m + (-3 if m > 2 else 9)) + 2) // 5 + d - 1
  cdef int64_t doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
  return era * 146097 + doe - 719468


cdef inline object _ts_to_datetime(int64_t val64, int unit_kind, object tz):
  cdef int64_t days, rem, sec_of_day
  cdef int cy, cm, cd, hh, mm, ss, us
  if unit_kind == 0:  # us
    days = val64 // 86400000000
    rem = val64 % 86400000000
    if rem < 0:
      rem += 86400000000
      days -= 1
    _civil_from_days(days, &cy, &cm, &cd)
    if 1 <= cy <= 9999:
      sec_of_day = rem // 1000000
      us = <int>(rem % 1000000)
      hh = <int>(sec_of_day // 3600)
      mm = <int>((sec_of_day % 3600) // 60)
      ss = <int>(sec_of_day % 60)
      return datetime_new(cy, cm, cd, hh, mm, ss, us, tz)
    if tz is None:
      return _EPOCH_NAIVE + _TIMEDELTA(microseconds=val64)
    return _py_datetime.datetime(1970, 1, 1, tzinfo=tz) + _TIMEDELTA(microseconds=val64)
  elif unit_kind == 1:  # ms
    days = val64 // 86400000
    rem = val64 % 86400000
    if rem < 0:
      rem += 86400000
      days -= 1
    _civil_from_days(days, &cy, &cm, &cd)
    if 1 <= cy <= 9999:
      sec_of_day = rem // 1000
      us = <int>((rem % 1000) * 1000)
      hh = <int>(sec_of_day // 3600)
      mm = <int>((sec_of_day % 3600) // 60)
      ss = <int>(sec_of_day % 60)
      return datetime_new(cy, cm, cd, hh, mm, ss, us, tz)
    if tz is None:
      return _EPOCH_NAIVE + _TIMEDELTA(milliseconds=val64)
    return _py_datetime.datetime(1970, 1, 1, tzinfo=tz) + _TIMEDELTA(milliseconds=val64)
  else:  # s
    days = val64 // 86400
    rem = val64 % 86400
    if rem < 0:
      rem += 86400
      days -= 1
    _civil_from_days(days, &cy, &cm, &cd)
    if 1 <= cy <= 9999:
      hh = <int>(rem // 3600)
      mm = <int>((rem % 3600) // 60)
      ss = <int>(rem % 60)
      return datetime_new(cy, cm, cd, hh, mm, ss, 0, tz)
    if tz is None:
      return _EPOCH_NAIVE + _TIMEDELTA(seconds=val64)
    return _py_datetime.datetime(1970, 1, 1, tzinfo=tz) + _TIMEDELTA(seconds=val64)


# ---------------------------------------------------------------------------
# 1. timestamp_array_to_pylist (preserved existing API)
# ---------------------------------------------------------------------------

cdef int _fill_timestamp_chunk(
    object arr,
    int unit_kind,
    object tz,
    list out,
    Py_ssize_t out_offset) except -1:
  cdef Py_ssize_t n = len(arr)
  if n == 0:
    return 0
  cdef Py_ssize_t arr_offset = arr.offset
  cdef list bufs = arr.buffers()
  if len(bufs) < 2 or bufs[1] is None:
    return -2

  cdef Py_buffer vbuf
  cdef Py_buffer dbuf
  cdef bint has_vbuf = False
  cdef const uint8_t *validity = NULL
  cdef const int64_t *vals = NULL
  cdef Py_ssize_t i, idx
  cdef object item

  if arr.null_count > 0 and bufs[0] is not None:
    if PyObject_GetBuffer(bufs[0], &vbuf, PyBUF_SIMPLE) != 0:
      return -2
    if vbuf.len < ((n + arr_offset + 7) >> 3):
      PyBuffer_Release(&vbuf)
      return -2
    has_vbuf = True
    validity = <const uint8_t*>vbuf.buf

  if PyObject_GetBuffer(bufs[1], &dbuf, PyBUF_SIMPLE) != 0:
    if has_vbuf:
      PyBuffer_Release(&vbuf)
    return -2
  if dbuf.len < (n + arr_offset) * <Py_ssize_t>sizeof(int64_t):
    PyBuffer_Release(&dbuf)
    if has_vbuf:
      PyBuffer_Release(&vbuf)
    return -2

  try:
    vals = <const int64_t*>dbuf.buf
    for i in range(n):
      idx = i + arr_offset
      if validity != NULL and ((validity[idx >> 3] & (1 << (idx & 7))) == 0):
        item = None
      else:
        item = _ts_to_datetime(vals[idx], unit_kind, tz)
      Py_INCREF(item)
      PyList_SET_ITEM(out, out_offset + i, item)
  finally:
    PyBuffer_Release(&dbuf)
    if has_vbuf:
      PyBuffer_Release(&vbuf)
  return 0


def timestamp_array_to_pylist(col):
  """Fast Cython replacement for ``col.to_pylist()`` on timestamp[us|ms|s] columns.

  Returns None if the column type/timezone is unsupported (caller falls back to
  ``col.to_pylist()``).
  """
  t = col.type
  if not pa.types.is_timestamp(t):
    return None
  unit = t.unit
  cdef int unit_kind
  if unit == 'us':
    unit_kind = 0
  elif unit == 'ms':
    unit_kind = 1
  elif unit == 's':
    unit_kind = 2
  else:
    return None

  cdef object tz = None
  if t.tz is not None:
    tz = _UTC_ZONE_CACHE.get(t.tz)
    if tz is None:
      return None

  cdef Py_ssize_t total = len(col)
  if total == 0:
    return []
  cdef list out = PyList_New(total)
  cdef Py_ssize_t pos = 0
  cdef int rc
  if isinstance(col, pa.ChunkedArray):
    for chunk in col.chunks:
      rc = _fill_timestamp_chunk(chunk, unit_kind, tz, out, pos)
      if rc == -2:
        return None
      pos += len(chunk)
  else:
    rc = _fill_timestamp_chunk(col, unit_kind, tz, out, 0)
    if rc == -2:
      return None
  return out


# ---------------------------------------------------------------------------
# 2. extract_columns_from_dicts (preserved existing API)
# ---------------------------------------------------------------------------

def extract_columns_from_dicts(list rows, list interned_names):
  """Transpose list[dict] into a list of per-column Python lists in C.

  Returns None if any element is not an exact dict (caller falls back to
  ``pa.RecordBatch.from_pylist``).
  """
  cdef Py_ssize_t nrows = PyList_GET_SIZE(rows)
  cdef Py_ssize_t ncols = PyList_GET_SIZE(interned_names)
  cdef list cols = PyList_New(ncols)
  cdef Py_ssize_t c, i
  cdef list col
  cdef object row_obj, key, val
  cdef PyObject *raw

  for c in range(ncols):
    col = PyList_New(nrows)
    Py_INCREF(col)
    PyList_SET_ITEM(cols, c, col)

  for i in range(nrows):
    row_obj = <object>PyList_GET_ITEM(rows, i)
    if not PyDict_CheckExact(row_obj):
      return None
    for c in range(ncols):
      key = <object>PyList_GET_ITEM(interned_names, c)
      raw = PyDict_GetItemWithError(row_obj, key)
      if raw != NULL:
        val = <object>raw
      elif PyErr_Occurred():
        PyErr_Clear()
        return None
      else:
        val = None
      col = <list>PyList_GET_ITEM(cols, c)
      Py_INCREF(val)
      PyList_SET_ITEM(col, i, val)
  return cols


# ---------------------------------------------------------------------------
# 3. Direct Cython Arrow RecordBatch -> list[dict] decoder
# ---------------------------------------------------------------------------

cdef class _BufGuard:
  cdef Py_buffer view
  cdef bint acquired

  def __cinit__(self):
    self.acquired = False

  cdef int acquire(self, object obj, Py_ssize_t min_bytes) except -1:
    if obj is None:
      return 0
    if PyObject_GetBuffer(obj, &self.view, PyBUF_SIMPLE) != 0:
      PyErr_Clear()
      return 0
    if self.view.len < min_bytes:
      PyBuffer_Release(&self.view)
      return 0
    self.acquired = True
    return 1

  cdef void release(self) noexcept:
    if self.acquired:
      PyBuffer_Release(&self.view)
      self.acquired = False

  def __dealloc__(self):
    self.release()


cdef class _ColNode:
  cdef int kind
  cdef Py_ssize_t arr_offset
  cdef Py_ssize_t data_len
  cdef const uint8_t* validity
  cdef const uint8_t* data
  cdef const int32_t* off32
  cdef const int64_t* off64
  cdef object tz
  cdef _ColNode child
  cdef list children
  cdef list child_keys
  cdef list fallback_list
  cdef list refs
  cdef bint sc_enabled
  cdef uint32_t sc_hits
  cdef uint32_t sc_misses
  cdef list str_cache
  cdef const char* sc_ptr[512]
  cdef uint8_t sc_len[512]

  def __cinit__(self):
    self.kind = _K_FALLBACK
    self.arr_offset = 0
    self.data_len = 0
    self.validity = NULL
    self.data = NULL
    self.off32 = NULL
    self.off64 = NULL
    self.tz = None
    self.child = None
    self.children = None
    self.child_keys = None
    self.fallback_list = None
    self.refs = []
    self.sc_enabled = False
    self.sc_hits = 0
    self.sc_misses = 0
    self.str_cache = None


cdef _ColNode _make_fallback_node(object arr):
  cdef _ColNode node = _ColNode()
  node.kind = _K_FALLBACK
  node.fallback_list = arr.to_pylist()
  return node


cdef int _bind_validity(_ColNode node, object arr, list bufs, Py_ssize_t n, Py_ssize_t arr_offset) except -1:
  cdef _BufGuard vg
  if arr.null_count == 0:
    node.validity = NULL
    return 1
  if len(bufs) < 1 or bufs[0] is None:
    return 0
  vg = _BufGuard()
  if not vg.acquire(bufs[0], (n + arr_offset + 7) >> 3):
    return 0
  node.validity = <const uint8_t*>vg.view.buf
  node.refs.append(vg)
  return 1


cdef _ColNode _build_col_node(object arr):
  cdef Py_ssize_t n = len(arr)
  cdef Py_ssize_t arr_offset = arr.offset
  cdef object t = arr.type
  cdef _ColNode node = _ColNode()
  cdef list bufs
  cdef _BufGuard dg, og
  cdef Py_ssize_t elem_size = 0
  cdef Py_ssize_t min_bytes = 0
  cdef int kind = -1
  cdef object tz = None
  cdef Py_ssize_t nc, j
  cdef list cnodes, ckeys

  node.arr_offset = arr_offset

  if n == 0:
    node.kind = _K_FALLBACK
    node.fallback_list = []
    return node

  # Fixed-width numeric / temporal / bool types
  if pa.types.is_int64(t):
    kind = _K_INT64
    elem_size = 8
  elif pa.types.is_int32(t):
    kind = _K_INT32
    elem_size = 4
  elif pa.types.is_int16(t):
    kind = _K_INT16
    elem_size = 2
  elif pa.types.is_int8(t):
    kind = _K_INT8
    elem_size = 1
  elif pa.types.is_uint64(t):
    kind = _K_UINT64
    elem_size = 8
  elif pa.types.is_uint32(t):
    kind = _K_UINT32
    elem_size = 4
  elif pa.types.is_uint16(t):
    kind = _K_UINT16
    elem_size = 2
  elif pa.types.is_uint8(t):
    kind = _K_UINT8
    elem_size = 1
  elif pa.types.is_float64(t):
    kind = _K_FLOAT64
    elem_size = 8
  elif pa.types.is_float32(t):
    kind = _K_FLOAT32
    elem_size = 4
  elif pa.types.is_boolean(t):
    kind = _K_BOOL
    elem_size = 0  # bit-packed
  elif pa.types.is_timestamp(t):
    unit = t.unit
    if unit == 'us':
      kind = _K_TS_US
    elif unit == 'ms':
      kind = _K_TS_MS
    elif unit == 's':
      kind = _K_TS_S
    else:
      return _make_fallback_node(arr)
    if t.tz is not None:
      tz = _UTC_ZONE_CACHE.get(t.tz)
      if tz is None:
        return _make_fallback_node(arr)
    node.tz = tz
    elem_size = 8
  elif pa.types.is_date32(t):
    kind = _K_DATE32
    elem_size = 4

  if kind != -1:
    bufs = arr.buffers()
    node.refs.append(bufs)
    if len(bufs) < 2 or bufs[1] is None:
      return _make_fallback_node(arr)
    if not _bind_validity(node, arr, bufs, n, arr_offset):
      return _make_fallback_node(arr)
    min_bytes = ((n + arr_offset + 7) >> 3) if kind == _K_BOOL else (n + arr_offset) * elem_size
    dg = _BufGuard()
    if not dg.acquire(bufs[1], min_bytes):
      return _make_fallback_node(arr)
    node.data = <const uint8_t*>dg.view.buf
    node.data_len = dg.view.len
    node.refs.append(dg)
    node.kind = kind
    return node

  # Variable-length string / binary
  if pa.types.is_string(t) or pa.types.is_binary(t):
    bufs = arr.buffers()
    node.refs.append(bufs)
    if len(bufs) < 3 or bufs[1] is None:
      return _make_fallback_node(arr)
    if not _bind_validity(node, arr, bufs, n, arr_offset):
      return _make_fallback_node(arr)
    og = _BufGuard()
    if not og.acquire(bufs[1], (n + arr_offset + 1) * <Py_ssize_t>sizeof(int32_t)):
      return _make_fallback_node(arr)
    node.off32 = <const int32_t*>og.view.buf
    node.refs.append(og)
    if bufs[2] is not None:
      dg = _BufGuard()
      if not dg.acquire(bufs[2], 0):
        return _make_fallback_node(arr)
      node.data = <const uint8_t*>dg.view.buf
      node.data_len = dg.view.len
      node.refs.append(dg)
    else:
      node.data = NULL
      node.data_len = 0
    if node.off32[arr_offset] < 0 or node.off32[arr_offset + n] > node.data_len:
      return _make_fallback_node(arr)
    if pa.types.is_string(t):
      node.kind = _K_STRING
      node.sc_enabled = True
      memset(node.sc_len, 0, 512)
    else:
      node.kind = _K_BINARY
    return node

  if pa.types.is_large_string(t) or pa.types.is_large_binary(t):
    bufs = arr.buffers()
    node.refs.append(bufs)
    if len(bufs) < 3 or bufs[1] is None:
      return _make_fallback_node(arr)
    if not _bind_validity(node, arr, bufs, n, arr_offset):
      return _make_fallback_node(arr)
    og = _BufGuard()
    if not og.acquire(bufs[1], (n + arr_offset + 1) * <Py_ssize_t>sizeof(int64_t)):
      return _make_fallback_node(arr)
    node.off64 = <const int64_t*>og.view.buf
    node.refs.append(og)
    if bufs[2] is not None:
      dg = _BufGuard()
      if not dg.acquire(bufs[2], 0):
        return _make_fallback_node(arr)
      node.data = <const uint8_t*>dg.view.buf
      node.data_len = dg.view.len
      node.refs.append(dg)
    else:
      node.data = NULL
      node.data_len = 0
    if node.off64[arr_offset] < 0 or node.off64[arr_offset + n] > node.data_len:
      return _make_fallback_node(arr)
    node.kind = _K_LARGE_STRING if pa.types.is_large_string(t) else _K_LARGE_BINARY
    return node

  # List / LargeList
  if pa.types.is_list(t) or pa.types.is_large_list(t):
    bufs = arr.buffers()
    node.refs.append(bufs)
    if len(bufs) < 2 or bufs[1] is None:
      return _make_fallback_node(arr)
    if not _bind_validity(node, arr, bufs, n, arr_offset):
      return _make_fallback_node(arr)
    og = _BufGuard()
    if pa.types.is_list(t):
      if not og.acquire(bufs[1], (n + arr_offset + 1) * <Py_ssize_t>sizeof(int32_t)):
        return _make_fallback_node(arr)
      node.off32 = <const int32_t*>og.view.buf
      node.kind = _K_LIST
    else:
      if not og.acquire(bufs[1], (n + arr_offset + 1) * <Py_ssize_t>sizeof(int64_t)):
        return _make_fallback_node(arr)
      node.off64 = <const int64_t*>og.view.buf
      node.kind = _K_LARGE_LIST
    node.refs.append(og)
    values_arr = arr.values
    node.data_len = len(values_arr)
    if node.kind == _K_LIST:
      if node.off32[arr_offset] < 0 or node.off32[arr_offset + n] > node.data_len:
        return _make_fallback_node(arr)
    else:
      if node.off64[arr_offset] < 0 or node.off64[arr_offset + n] > node.data_len:
        return _make_fallback_node(arr)
    node.child = _build_col_node(values_arr)
    return node

  # Struct
  if pa.types.is_struct(t):
    nc = t.num_fields
    ckeys = [_sys.intern(t.field(j).name) for j in range(nc)]
    if len(set(ckeys)) != nc:
      return _make_fallback_node(arr)
    bufs = arr.buffers()
    node.refs.append(bufs)
    if not _bind_validity(node, arr, bufs, n, arr_offset):
      return _make_fallback_node(arr)
    cnodes = [_build_col_node(arr.field(j)) for j in range(nc)]
    node.children = cnodes
    node.child_keys = ckeys
    node.kind = _K_STRUCT
    return node

  return _make_fallback_node(arr)


cdef inline object _decode_utf8_cached(
    _ColNode node, const char *ptr, Py_ssize_t slen):
  cdef uint32_t h, slot
  cdef Py_ssize_t tmp_len = 0
  cdef const char *cptr
  cdef object s
  if slen == 0:
    return ''
  if node.sc_enabled and slen <= 32:
    h = (<uint32_t>slen * <uint32_t>2654435761U
         ^ (<uint32_t><uint8_t>ptr[0] * 31U)
         ^ (<uint32_t><uint8_t>ptr[slen >> 1] * 131U)
         ^ (<uint32_t><uint8_t>ptr[slen - 1] * 1000003U))
    if slen >= 2:
      h ^= <uint32_t><uint8_t>ptr[slen - 2] * 65599U
    slot = (h ^ (h >> 16)) & 511U
    if node.sc_len[slot] == slen and memcmp(node.sc_ptr[slot], ptr, slen) == 0:
      node.sc_hits += 1
      return <object>PyList_GET_ITEM(node.str_cache, slot)
    node.sc_misses += 1
    if (node.sc_misses & 255U) == 0 and node.sc_hits < (node.sc_misses >> 1):
      node.sc_enabled = False
      return PyUnicode_DecodeUTF8(ptr, slen, NULL)
    s = PyUnicode_DecodeUTF8(ptr, slen, NULL)
    if node.str_cache is None:
      node.str_cache = [None] * 512
    cptr = PyUnicode_AsUTF8AndSize(s, &tmp_len)
    if tmp_len == slen:
      node.str_cache[slot] = s
      node.sc_ptr[slot] = cptr
      node.sc_len[slot] = <uint8_t>slen
    return s
  return PyUnicode_DecodeUTF8(ptr, slen, NULL)


cdef object _read_elem(_ColNode node, Py_ssize_t local_idx):
  cdef int kind = node.kind
  if kind == _K_FALLBACK:
    return <object>PyList_GET_ITEM(node.fallback_list, local_idx)

  cdef Py_ssize_t raw_idx = local_idx + node.arr_offset
  if node.validity != NULL and ((node.validity[raw_idx >> 3] & (1 << (raw_idx & 7))) == 0):
    return None

  cdef Py_ssize_t s, e, m, k, nc, c
  cdef int cy, cm, cd
  cdef list lst
  cdef dict d
  cdef object item, key
  cdef _ColNode child_node

  if kind == _K_INT64:
    return PyLong_FromLongLong((<const int64_t*>node.data)[raw_idx])
  elif kind == _K_STRING:
    s = node.off32[raw_idx]
    e = node.off32[raw_idx + 1]
    return _decode_utf8_cached(node, <const char*>node.data + s, e - s)
  elif kind == _K_FLOAT64:
    return PyFloat_FromDouble((<const double*>node.data)[raw_idx])
  elif kind == _K_BOOL:
    return True if ((node.data[raw_idx >> 3] >> (raw_idx & 7)) & 1) else False
  elif kind == _K_BINARY:
    s = node.off32[raw_idx]
    e = node.off32[raw_idx + 1]
    if e == s:
      return b''
    return PyBytes_FromStringAndSize(<const char*>node.data + s, e - s)
  elif kind == _K_TS_US:
    return _ts_to_datetime((<const int64_t*>node.data)[raw_idx], 0, node.tz)
  elif kind == _K_LIST:
    s = node.off32[raw_idx]
    e = node.off32[raw_idx + 1]
    m = e - s
    lst = PyList_New(m)
    child_node = node.child
    if child_node.validity == NULL:
      if child_node.kind == _K_STRING:
        for k in range(m):
          c = child_node.arr_offset + s + k
          nc = child_node.off32[c]
          item = _decode_utf8_cached(
              child_node,
              <const char*>child_node.data + nc,
              child_node.off32[c + 1] - nc)
          Py_INCREF(item)
          PyList_SET_ITEM(lst, k, item)
        return lst
      elif child_node.kind == _K_FLOAT32:
        for k in range(m):
          item = PyFloat_FromDouble(
              (<const float*>child_node.data)[child_node.arr_offset + s + k])
          Py_INCREF(item)
          PyList_SET_ITEM(lst, k, item)
        return lst
      elif child_node.kind == _K_FLOAT64:
        for k in range(m):
          item = PyFloat_FromDouble(
              (<const double*>child_node.data)[child_node.arr_offset + s + k])
          Py_INCREF(item)
          PyList_SET_ITEM(lst, k, item)
        return lst
      elif child_node.kind == _K_INT64:
        for k in range(m):
          item = PyLong_FromLongLong(
              (<const int64_t*>child_node.data)[child_node.arr_offset + s + k])
          Py_INCREF(item)
          PyList_SET_ITEM(lst, k, item)
        return lst
    for k in range(m):
      item = _read_elem(child_node, s + k)
      Py_INCREF(item)
      PyList_SET_ITEM(lst, k, item)
    return lst
  elif kind == _K_STRUCT:
    nc = PyList_GET_SIZE(node.children)
    d = _PyDict_NewPresized(nc)
    for c in range(nc):
      child_node = <_ColNode>PyList_GET_ITEM(node.children, c)
      key = <object>PyList_GET_ITEM(node.child_keys, c)
      item = _read_elem(child_node, local_idx)
      PyDict_SetItem(d, key, item)
    return d
  elif kind == _K_INT32:
    return PyLong_FromLongLong((<const int32_t*>node.data)[raw_idx])
  elif kind == _K_FLOAT32:
    return PyFloat_FromDouble((<const float*>node.data)[raw_idx])
  elif kind == _K_TS_MS:
    return _ts_to_datetime((<const int64_t*>node.data)[raw_idx], 1, node.tz)
  elif kind == _K_TS_S:
    return _ts_to_datetime((<const int64_t*>node.data)[raw_idx], 2, node.tz)
  elif kind == _K_DATE32:
    _civil_from_days((<const int32_t*>node.data)[raw_idx], &cy, &cm, &cd)
    return date_new(cy, cm, cd)
  elif kind == _K_LARGE_STRING:
    s = <Py_ssize_t>node.off64[raw_idx]
    e = <Py_ssize_t>node.off64[raw_idx + 1]
    if e == s:
      return ''
    return PyUnicode_DecodeUTF8(<const char*>node.data + s, e - s, NULL)
  elif kind == _K_LARGE_BINARY:
    s = <Py_ssize_t>node.off64[raw_idx]
    e = <Py_ssize_t>node.off64[raw_idx + 1]
    if e == s:
      return b''
    return PyBytes_FromStringAndSize(<const char*>node.data + s, e - s)
  elif kind == _K_LARGE_LIST:
    s = <Py_ssize_t>node.off64[raw_idx]
    e = <Py_ssize_t>node.off64[raw_idx + 1]
    m = e - s
    lst = PyList_New(m)
    child_node = node.child
    for k in range(m):
      item = _read_elem(child_node, s + k)
      Py_INCREF(item)
      PyList_SET_ITEM(lst, k, item)
    return lst
  elif kind == _K_INT16:
    return PyLong_FromLongLong((<const int16_t*>node.data)[raw_idx])
  elif kind == _K_INT8:
    return PyLong_FromLongLong((<const int8_t*>node.data)[raw_idx])
  elif kind == _K_UINT64:
    return PyLong_FromUnsignedLongLong((<const uint64_t*>node.data)[raw_idx])
  elif kind == _K_UINT32:
    return PyLong_FromUnsignedLongLong((<const uint32_t*>node.data)[raw_idx])
  elif kind == _K_UINT16:
    return PyLong_FromUnsignedLongLong((<const uint16_t*>node.data)[raw_idx])
  elif kind == _K_UINT8:
    return PyLong_FromUnsignedLongLong(node.data[raw_idx])
  return None


cdef class ArrowBatchDictIter:
  cdef Py_ssize_t idx
  cdef Py_ssize_t end
  cdef Py_ssize_t ncols
  cdef list col_nodes
  cdef list col_keys

  def __cinit__(
      self,
      list col_nodes,
      list col_keys,
      Py_ssize_t start,
      Py_ssize_t end):
    self.col_nodes = col_nodes
    self.col_keys = col_keys
    self.ncols = PyList_GET_SIZE(col_nodes)
    self.idx = start
    self.end = end

  def __iter__(self):
    return self

  def __next__(self):
    cdef Py_ssize_t row_idx = self.idx
    if row_idx >= self.end:
      raise StopIteration
    self.idx = row_idx + 1
    cdef Py_ssize_t ncols = self.ncols
    cdef Py_ssize_t c
    cdef dict d = _PyDict_NewPresized(ncols)
    cdef _ColNode node
    cdef object key, val
    for c in range(ncols):
      node = <_ColNode>PyList_GET_ITEM(self.col_nodes, c)
      key = <object>PyList_GET_ITEM(self.col_keys, c)
      val = _read_elem(node, row_idx)
      PyDict_SetItem(d, key, val)
    return d


def iter_arrow_batch_dicts(batch):
  """Return a streaming Cython iterator decoding a PyArrow RecordBatch to dicts.

  Yields one dict at a time so live working set stays in CPython's L1 freelist
  with zero intermediate per-column lists. Returns None if schema has duplicate
  column names.
  """
  cdef Py_ssize_t num_rows = batch.num_rows
  if num_rows == 0:
    return iter(())
  schema = batch.schema
  cdef Py_ssize_t ncols = len(schema)
  if ncols == 0:
    return ({} for _ in range(num_rows))
  cdef list col_keys = [_sys.intern(name) for name in schema.names]
  if len(set(col_keys)) != ncols:
    return None
  cdef list col_nodes = [_build_col_node(batch.column(c)) for c in range(ncols)]
  return ArrowBatchDictIter(col_nodes, col_keys, 0, num_rows)


def arrow_batch_to_dicts(batch, Py_ssize_t start=0, Py_ssize_t count=-1):
  """Decode a PyArrow RecordBatch directly into ``list[dict]`` from C buffers.

  Returns None if the schema has duplicate column names (caller falls back to
  ``batch.to_pylist()``).
  """
  cdef Py_ssize_t num_rows = batch.num_rows
  if start < 0:
    start = 0
  if count < 0 or start + count > num_rows:
    count = num_rows - start
  if count <= 0:
    return []

  schema = batch.schema
  cdef Py_ssize_t ncols = len(schema)
  if ncols == 0:
    return [{} for _ in range(count)]

  cdef list col_keys = [_sys.intern(name) for name in schema.names]
  if len(set(col_keys)) != ncols:
    return None

  cdef list col_nodes = [_build_col_node(batch.column(c)) for c in range(ncols)]
  cdef list out = PyList_New(count)
  cdef Py_ssize_t r, row_idx, c
  cdef dict d
  cdef _ColNode node
  cdef object key, val

  for r in range(count):
    row_idx = start + r
    d = _PyDict_NewPresized(ncols)
    for c in range(ncols):
      node = <_ColNode>PyList_GET_ITEM(col_nodes, c)
      key = <object>PyList_GET_ITEM(col_keys, c)
      val = _read_elem(node, row_idx)
      PyDict_SetItem(d, key, val)
    Py_INCREF(d)
    PyList_SET_ITEM(out, r, d)
  return out


# ---------------------------------------------------------------------------
# 4. Direct Cython list[dict] -> PyArrow RecordBatch encoder
# ---------------------------------------------------------------------------

cdef inline bytearray _alloc_zero_ba(Py_ssize_t size):
  cdef bytearray ba = PyByteArray_FromStringAndSize(NULL, size)
  if size > 0:
    memset(PyByteArray_AS_STRING(ba), 0, size)
  return ba


cdef inline bytearray _alloc_ones_bitmap(Py_ssize_t n):
  cdef Py_ssize_t nbytes = (n + 7) >> 3
  cdef bytearray ba = PyByteArray_FromStringAndSize(NULL, nbytes)
  if nbytes > 0:
    memset(PyByteArray_AS_STRING(ba), 0xFF, nbytes)
  return ba


cdef inline object _get_dict_field(list rows, Py_ssize_t i, object key, bint *is_missing_or_null):
  cdef object row_obj = <object>PyList_GET_ITEM(rows, i)
  cdef PyObject *raw
  if row_obj is None:
    is_missing_or_null[0] = True
    return None
  if not PyDict_CheckExact(row_obj):
    is_missing_or_null[0] = False
    return None
  raw = PyDict_GetItemWithError(row_obj, key)
  if raw == NULL:
    if PyErr_Occurred():
      PyErr_Clear()
      is_missing_or_null[0] = False
      return None
    is_missing_or_null[0] = True
    return None
  if <object>raw is None:
    is_missing_or_null[0] = True
    return None
  is_missing_or_null[0] = False
  return <object>raw


cdef object _build_int64_arr(list rows, object key, bint nullable, bint is_int32):
  cdef Py_ssize_t n = PyList_GET_SIZE(rows)
  cdef Py_ssize_t i
  cdef bytearray data_ba = _alloc_zero_ba(n * (4 if is_int32 else 8))
  cdef int64_t *d64 = <int64_t*>PyByteArray_AS_STRING(data_ba)
  cdef int32_t *d32 = <int32_t*>PyByteArray_AS_STRING(data_ba)
  cdef bytearray val_ba = None
  cdef uint8_t *vptr = NULL
  cdef Py_ssize_t null_count = 0
  cdef bint is_null
  cdef object v
  cdef int overflow = 0
  cdef long long lv

  for i in range(n):
    v = _get_dict_field(rows, i, key, &is_null)
    if v is None:
      if not is_null:
        return None
      if not nullable:
        return None
      if val_ba is None:
        val_ba = _alloc_ones_bitmap(n)
        vptr = <uint8_t*>PyByteArray_AS_STRING(val_ba)
      vptr[i >> 3] &= ~(1 << (i & 7))
      null_count += 1
    else:
      if not PyLong_CheckExact(v):
        return None
      lv = PyLong_AsLongLongAndOverflow(v, &overflow)
      if overflow != 0:
        return None
      if is_int32:
        if lv < -2147483648LL or lv > 2147483647LL:
          return None
        d32[i] = <int32_t>lv
      else:
        d64[i] = <int64_t>lv

  val_buf = pa.py_buffer(val_ba) if val_ba is not None else None
  return pa.Array.from_buffers(
      pa.int32() if is_int32 else pa.int64(),
      n,
      [val_buf, pa.py_buffer(data_ba)],
      null_count=null_count)


cdef object _build_float_arr(list rows, object key, bint nullable, bint is_f32):
  cdef Py_ssize_t n = PyList_GET_SIZE(rows)
  cdef Py_ssize_t i
  cdef bytearray data_ba = _alloc_zero_ba(n * (4 if is_f32 else 8))
  cdef double *d64 = <double*>PyByteArray_AS_STRING(data_ba)
  cdef float *d32 = <float*>PyByteArray_AS_STRING(data_ba)
  cdef bytearray val_ba = None
  cdef uint8_t *vptr = NULL
  cdef Py_ssize_t null_count = 0
  cdef bint is_null
  cdef object v
  cdef double dv

  for i in range(n):
    v = _get_dict_field(rows, i, key, &is_null)
    if v is None:
      if not is_null or not nullable:
        return None
      if val_ba is None:
        val_ba = _alloc_ones_bitmap(n)
        vptr = <uint8_t*>PyByteArray_AS_STRING(val_ba)
      vptr[i >> 3] &= ~(1 << (i & 7))
      null_count += 1
    else:
      if PyFloat_CheckExact(v):
        dv = PyFloat_AS_DOUBLE(v)
      elif PyLong_CheckExact(v):
        dv = PyLong_AsDouble(v)
        if dv == -1.0 and PyErr_Occurred():
          PyErr_Clear()
          return None
      else:
        return None
      if is_f32:
        d32[i] = <float>dv
      else:
        d64[i] = dv

  val_buf = pa.py_buffer(val_ba) if val_ba is not None else None
  return pa.Array.from_buffers(
      pa.float32() if is_f32 else pa.float64(),
      n,
      [val_buf, pa.py_buffer(data_ba)],
      null_count=null_count)


cdef object _build_bool_arr(list rows, object key, bint nullable):
  cdef Py_ssize_t n = PyList_GET_SIZE(rows)
  cdef Py_ssize_t i
  cdef bytearray data_ba = _alloc_zero_ba((n + 7) >> 3)
  cdef uint8_t *dptr = <uint8_t*>PyByteArray_AS_STRING(data_ba)
  cdef bytearray val_ba = None
  cdef uint8_t *vptr = NULL
  cdef Py_ssize_t null_count = 0
  cdef bint is_null
  cdef object v

  for i in range(n):
    v = _get_dict_field(rows, i, key, &is_null)
    if v is None:
      if not is_null or not nullable:
        return None
      if val_ba is None:
        val_ba = _alloc_ones_bitmap(n)
        vptr = <uint8_t*>PyByteArray_AS_STRING(val_ba)
      vptr[i >> 3] &= ~(1 << (i & 7))
      null_count += 1
    elif v is True:
      dptr[i >> 3] |= (1 << (i & 7))
    elif v is False:
      pass
    else:
      return None

  val_buf = pa.py_buffer(val_ba) if val_ba is not None else None
  return pa.Array.from_buffers(
      pa.bool_(), n, [val_buf, pa.py_buffer(data_ba)], null_count=null_count)


cdef object _build_timestamp_arr(list rows, object key, object pa_type, bint nullable):
  cdef object unit = pa_type.unit
  cdef int unit_kind
  if unit == 'us':
    unit_kind = 0
  elif unit == 'ms':
    unit_kind = 1
  elif unit == 's':
    unit_kind = 2
  else:
    return None
  if pa_type.tz is not None and pa_type.tz not in ('UTC', 'Etc/UTC'):
    return None

  cdef Py_ssize_t n = PyList_GET_SIZE(rows)
  cdef Py_ssize_t i
  cdef bytearray data_ba = _alloc_zero_ba(n * 8)
  cdef int64_t *d64 = <int64_t*>PyByteArray_AS_STRING(data_ba)
  cdef bytearray val_ba = None
  cdef uint8_t *vptr = NULL
  cdef Py_ssize_t null_count = 0
  cdef bint is_null
  cdef object v, tzi
  cdef int64_t days, secs
  cdef int us

  for i in range(n):
    v = _get_dict_field(rows, i, key, &is_null)
    if v is None:
      if not is_null or not nullable:
        return None
      if val_ba is None:
        val_ba = _alloc_ones_bitmap(n)
        vptr = <uint8_t*>PyByteArray_AS_STRING(val_ba)
      vptr[i >> 3] &= ~(1 << (i & 7))
      null_count += 1
    else:
      if not PyDateTime_CheckExact(v):
        return None
      tzi = v.tzinfo
      if tzi is not None and tzi is not _UTC and tzi is not _ZI_UTC and tzi is not _ZI_ETC_UTC:
        return None
      days = _days_from_civil(
          PyDateTime_GET_YEAR(v),
          PyDateTime_GET_MONTH(v),
          PyDateTime_GET_DAY(v))
      secs = (
          days * 86400 +
          PyDateTime_DATE_GET_HOUR(v) * 3600 +
          PyDateTime_DATE_GET_MINUTE(v) * 60 +
          PyDateTime_DATE_GET_SECOND(v))
      us = PyDateTime_DATE_GET_MICROSECOND(v)
      if unit_kind == 0:
        d64[i] = secs * 1000000 + us
      elif unit_kind == 1:
        if us % 1000 != 0:
          return None
        d64[i] = secs * 1000 + (us // 1000)
      else:
        if us != 0:
          return None
        d64[i] = secs

  val_buf = pa.py_buffer(val_ba) if val_ba is not None else None
  return pa.Array.from_buffers(
      pa_type, n, [val_buf, pa.py_buffer(data_ba)], null_count=null_count)


cdef object _build_varlen_arr(list rows, object key, bint nullable, bint is_string):
  cdef Py_ssize_t n = PyList_GET_SIZE(rows)
  cdef Py_ssize_t i
  cdef bytearray off_ba = _alloc_zero_ba((n + 1) * 4)
  cdef int32_t *offs = <int32_t*>PyByteArray_AS_STRING(off_ba)
  cdef Py_ssize_t cap = n * 32
  if cap < 256:
    cap = 256
  cdef bytearray data_ba = PyByteArray_FromStringAndSize(NULL, cap)
  cdef char *dptr = PyByteArray_AS_STRING(data_ba)
  cdef Py_ssize_t pos = 0
  cdef bytearray val_ba = None
  cdef uint8_t *vptr = NULL
  cdef Py_ssize_t null_count = 0
  cdef bint is_null
  cdef object v
  cdef const char *src
  cdef Py_ssize_t slen = 0
  cdef Py_ssize_t new_cap

  offs[0] = 0
  for i in range(n):
    v = _get_dict_field(rows, i, key, &is_null)
    if v is None:
      if not is_null or not nullable:
        return None
      if val_ba is None:
        val_ba = _alloc_ones_bitmap(n)
        vptr = <uint8_t*>PyByteArray_AS_STRING(val_ba)
      vptr[i >> 3] &= ~(1 << (i & 7))
      null_count += 1
      offs[i + 1] = <int32_t>pos
    else:
      if is_string:
        if not PyUnicode_CheckExact(v):
          return None
        src = PyUnicode_AsUTF8AndSize(v, &slen)
      else:
        if not PyBytes_CheckExact(v):
          return None
        src = PyBytes_AS_STRING(v)
        slen = PyBytes_GET_SIZE(v)
      if pos + slen > 0x7FFFFFFF:
        return None
      if pos + slen > cap:
        new_cap = cap * 2
        while new_cap < pos + slen:
          new_cap *= 2
        PyByteArray_Resize(data_ba, new_cap)
        dptr = PyByteArray_AS_STRING(data_ba)
        cap = new_cap
      if slen > 0:
        memcpy(dptr + pos, src, slen)
        pos += slen
      offs[i + 1] = <int32_t>pos

  PyByteArray_Resize(data_ba, pos)
  val_buf = pa.py_buffer(val_ba) if val_ba is not None else None
  return pa.Array.from_buffers(
      pa.string() if is_string else pa.binary(),
      n,
      [val_buf, pa.py_buffer(off_ba), pa.py_buffer(data_ba)],
      null_count=null_count)


cdef object _build_list_string_arr(list rows, object key, object pa_type, bint nullable):
  cdef object value_field = pa_type.value_field
  cdef bint elem_nullable = value_field.nullable
  cdef bint is_string = pa.types.is_string(value_field.type)
  if not is_string and not pa.types.is_binary(value_field.type):
    return None

  cdef Py_ssize_t n = PyList_GET_SIZE(rows)
  cdef Py_ssize_t i, j, m
  cdef bytearray list_off_ba = _alloc_zero_ba((n + 1) * 4)
  cdef int32_t *loffs = <int32_t*>PyByteArray_AS_STRING(list_off_ba)
  cdef bytearray list_val_ba = None
  cdef uint8_t *lvptr = NULL
  cdef Py_ssize_t list_nulls = 0

  cdef Py_ssize_t e_cap = n * 4
  if e_cap < 64:
    e_cap = 64
  cdef bytearray elem_off_ba = _alloc_zero_ba((e_cap + 1) * 4)
  cdef int32_t *eoffs = <int32_t*>PyByteArray_AS_STRING(elem_off_ba)
  cdef Py_ssize_t e_count = 0
  cdef bytearray elem_val_ba = None
  cdef uint8_t *evptr = NULL
  cdef Py_ssize_t elem_nulls = 0

  cdef Py_ssize_t d_cap = e_cap * 16
  if d_cap < 256:
    d_cap = 256
  cdef bytearray data_ba = PyByteArray_FromStringAndSize(NULL, d_cap)
  cdef char *dptr = PyByteArray_AS_STRING(data_ba)
  cdef Py_ssize_t d_pos = 0

  cdef bint is_null
  cdef object v, item
  cdef list lst
  cdef const char *src
  cdef Py_ssize_t slen = 0
  cdef Py_ssize_t new_cap, old_vbytes, new_vbytes

  loffs[0] = 0
  eoffs[0] = 0
  for i in range(n):
    v = _get_dict_field(rows, i, key, &is_null)
    if v is None:
      if not is_null or not nullable:
        return None
      if list_val_ba is None:
        list_val_ba = _alloc_ones_bitmap(n)
        lvptr = <uint8_t*>PyByteArray_AS_STRING(list_val_ba)
      lvptr[i >> 3] &= ~(1 << (i & 7))
      list_nulls += 1
      loffs[i + 1] = <int32_t>e_count
    else:
      if not PyList_CheckExact(v):
        return None
      lst = <list>v
      m = PyList_GET_SIZE(lst)
      if e_count + m > 0x7FFFFFFF:
        return None
      if e_count + m > e_cap:
        new_cap = e_cap * 2
        while new_cap < e_count + m:
          new_cap *= 2
        PyByteArray_Resize(elem_off_ba, (new_cap + 1) * 4)
        eoffs = <int32_t*>PyByteArray_AS_STRING(elem_off_ba)
        if elem_val_ba is not None:
          old_vbytes = (e_cap + 7) >> 3
          new_vbytes = (new_cap + 7) >> 3
          PyByteArray_Resize(elem_val_ba, new_vbytes)
          evptr = <uint8_t*>PyByteArray_AS_STRING(elem_val_ba)
          if new_vbytes > old_vbytes:
            memset(evptr + old_vbytes, 0xFF, new_vbytes - old_vbytes)
        e_cap = new_cap
      for j in range(m):
        item = <object>PyList_GET_ITEM(lst, j)
        if item is None:
          if not elem_nullable:
            return None
          if elem_val_ba is None:
            elem_val_ba = _alloc_ones_bitmap(e_cap)
            evptr = <uint8_t*>PyByteArray_AS_STRING(elem_val_ba)
          evptr[e_count >> 3] &= ~(1 << (e_count & 7))
          elem_nulls += 1
          e_count += 1
          eoffs[e_count] = <int32_t>d_pos
        else:
          if is_string:
            if not PyUnicode_CheckExact(item):
              return None
            src = PyUnicode_AsUTF8AndSize(item, &slen)
          else:
            if not PyBytes_CheckExact(item):
              return None
            src = PyBytes_AS_STRING(item)
            slen = PyBytes_GET_SIZE(item)
          if d_pos + slen > 0x7FFFFFFF:
            return None
          if d_pos + slen > d_cap:
            new_cap = d_cap * 2
            while new_cap < d_pos + slen:
              new_cap *= 2
            PyByteArray_Resize(data_ba, new_cap)
            dptr = PyByteArray_AS_STRING(data_ba)
            d_cap = new_cap
          if slen > 0:
            memcpy(dptr + d_pos, src, slen)
            d_pos += slen
          e_count += 1
          eoffs[e_count] = <int32_t>d_pos
      loffs[i + 1] = <int32_t>e_count

  PyByteArray_Resize(elem_off_ba, (e_count + 1) * 4)
  PyByteArray_Resize(data_ba, d_pos)
  if elem_val_ba is not None:
    PyByteArray_Resize(elem_val_ba, (e_count + 7) >> 3)
  elem_val_buf = pa.py_buffer(elem_val_ba) if elem_val_ba is not None else None
  child_arr = pa.Array.from_buffers(
      value_field.type,
      e_count,
      [elem_val_buf, pa.py_buffer(elem_off_ba), pa.py_buffer(data_ba)],
      null_count=elem_nulls)
  list_val_buf = pa.py_buffer(list_val_ba) if list_val_ba is not None else None
  return pa.Array.from_buffers(
      pa_type,
      n,
      [list_val_buf, pa.py_buffer(list_off_ba)],
      null_count=list_nulls,
      children=[child_arr])


cdef object _build_struct_arr(list rows, object key, object pa_type, bint nullable):
  cdef Py_ssize_t n = PyList_GET_SIZE(rows)
  cdef Py_ssize_t i, nc, c
  cdef list sub_rows = PyList_New(n)
  cdef bytearray val_ba = None
  cdef uint8_t *vptr = NULL
  cdef Py_ssize_t null_count = 0
  cdef bint is_null
  cdef object v

  for i in range(n):
    v = _get_dict_field(rows, i, key, &is_null)
    if v is None:
      if not is_null or not nullable:
        return None
      if val_ba is None:
        val_ba = _alloc_ones_bitmap(n)
        vptr = <uint8_t*>PyByteArray_AS_STRING(val_ba)
      vptr[i >> 3] &= ~(1 << (i & 7))
      null_count += 1
      Py_INCREF(None)
      PyList_SET_ITEM(sub_rows, i, None)
    else:
      if not PyDict_CheckExact(v):
        return None
      Py_INCREF(v)
      PyList_SET_ITEM(sub_rows, i, v)

  nc = pa_type.num_fields
  cdef list child_arrs = []
  cdef object cf, ckey, carr
  for c in range(nc):
    cf = pa_type.field(c)
    if not cf.nullable and null_count > 0:
      return None
    ckey = _sys.intern(cf.name)
    carr = _build_col_arr(sub_rows, ckey, cf.type, cf.nullable)
    if carr is None:
      return None
    child_arrs.append(carr)

  val_buf = pa.py_buffer(val_ba) if val_ba is not None else None
  return pa.Array.from_buffers(
      pa_type, n, [val_buf], null_count=null_count, children=child_arrs)


cdef object _build_col_arr(list rows, object key, object pa_type, bint nullable):
  if pa.types.is_string(pa_type):
    return _build_varlen_arr(rows, key, nullable, True)
  elif pa.types.is_int64(pa_type):
    return _build_int64_arr(rows, key, nullable, False)
  elif pa.types.is_float64(pa_type):
    return _build_float_arr(rows, key, nullable, False)
  elif pa.types.is_boolean(pa_type):
    return _build_bool_arr(rows, key, nullable)
  elif pa.types.is_binary(pa_type):
    return _build_varlen_arr(rows, key, nullable, False)
  elif pa.types.is_timestamp(pa_type):
    return _build_timestamp_arr(rows, key, pa_type, nullable)
  elif pa.types.is_list(pa_type):
    return _build_list_string_arr(rows, key, pa_type, nullable)
  elif pa.types.is_struct(pa_type):
    return _build_struct_arr(rows, key, pa_type, nullable)
  elif pa.types.is_int32(pa_type):
    return _build_int64_arr(rows, key, nullable, True)
  elif pa.types.is_float32(pa_type):
    return _build_float_arr(rows, key, nullable, True)
  return None


cdef list _extract_single_col(list rows, object key):
  cdef Py_ssize_t n = PyList_GET_SIZE(rows)
  cdef list out = PyList_New(n)
  cdef Py_ssize_t i
  cdef object row_obj, val
  cdef PyObject *raw
  for i in range(n):
    row_obj = <object>PyList_GET_ITEM(rows, i)
    if not PyDict_CheckExact(row_obj):
      return None
    raw = PyDict_GetItemWithError(row_obj, key)
    if raw != NULL:
      val = <object>raw
    elif PyErr_Occurred():
      PyErr_Clear()
      return None
    else:
      val = None
    Py_INCREF(val)
    PyList_SET_ITEM(out, i, val)
  return out


def dicts_to_arrow_record_batch(list rows, object schema, list interned_names=None):
  """Encode ``list[dict]`` directly into a ``pa.RecordBatch`` from C buffers.

  Falls back per-column to ``pa.array(col, type=field.type)`` if a column uses
  an unsupported type or encounters non-conforming values, and returns None if
  any row is not an exact ``dict`` or schema has duplicate column names.
  """
  cdef Py_ssize_t n = PyList_GET_SIZE(rows)
  if n == 0:
    return pa.RecordBatch.from_pylist([], schema=schema)

  cdef Py_ssize_t ncols = len(schema)
  cdef list names
  if interned_names is not None and PyList_GET_SIZE(interned_names) == ncols:
    names = interned_names
  else:
    names = [_sys.intern(name) for name in schema.names]
    if len(set(names)) != ncols:
      return None

  cdef list arrays = []
  cdef Py_ssize_t c
  cdef object field, key, arr, col_vals
  for c in range(ncols):
    field = schema.field(c)
    key = <object>PyList_GET_ITEM(names, c)
    arr = _build_col_arr(rows, key, field.type, field.nullable)
    if arr is None:
      col_vals = _extract_single_col(rows, key)
      if col_vals is None:
        return None
      arr = pa.array(col_vals, type=field.type)
    arrays.append(arr)
  return pa.RecordBatch.from_arrays(arrays, schema=schema)


# ---------------------------------------------------------------------------
# 5. Streaming row-by-row dict -> PyArrow RecordBatch builder
# ---------------------------------------------------------------------------

cdef Py_ssize_t _MAX_VARLEN_HINT_BYTES = 64 * 1024 * 1024


cdef class _ColBuilder:
  """Incremental columnar C-buffer builder for one Arrow field."""
  cdef int kind
  cdef bint nullable
  cdef object pa_type
  cdef object key
  cdef Py_ssize_t initial_cap
  cdef Py_ssize_t cap
  cdef Py_ssize_t count
  cdef Py_ssize_t null_count
  cdef bytearray data_ba
  cdef char *dptr
  cdef Py_ssize_t d_cap
  cdef Py_ssize_t d_pos
  cdef Py_ssize_t d_hint
  cdef bytearray off_ba
  cdef int32_t *offs
  cdef bytearray val_ba
  cdef uint8_t *vptr
  cdef _ColBuilder child
  cdef list children
  cdef Py_ssize_t nchildren

  def __cinit__(self):
    self.kind = _K_FALLBACK
    self.nullable = True
    self.pa_type = None
    self.key = None
    self.initial_cap = 16
    self.cap = 0
    self.count = 0
    self.null_count = 0
    self.data_ba = None
    self.dptr = NULL
    self.d_cap = 0
    self.d_pos = 0
    self.d_hint = 0
    self.off_ba = None
    self.offs = NULL
    self.val_ba = None
    self.vptr = NULL
    self.child = None
    self.children = None
    self.nchildren = 0

  cdef int _ensure_row_cap(self) except -1:
    cdef Py_ssize_t old_cap = self.cap
    cdef Py_ssize_t new_cap
    cdef Py_ssize_t old_vb, new_vb, old_bb, new_bb, elem_sz, init_d
    if self.count < old_cap:
      return 0
    if old_cap == 0:
      new_cap = self.initial_cap if self.initial_cap >= 16 else 16
    else:
      new_cap = old_cap * 2
    if (self.kind == _K_INT64 or self.kind == _K_FLOAT64 or
        self.kind == _K_TS_US or self.kind == _K_TS_MS or self.kind == _K_TS_S):
      elem_sz = 8
      if self.data_ba is None:
        self.data_ba = PyByteArray_FromStringAndSize(NULL, new_cap * elem_sz)
      else:
        PyByteArray_Resize(self.data_ba, new_cap * elem_sz)
      self.dptr = PyByteArray_AS_STRING(self.data_ba)
    elif self.kind == _K_INT32 or self.kind == _K_FLOAT32:
      elem_sz = 4
      if self.data_ba is None:
        self.data_ba = PyByteArray_FromStringAndSize(NULL, new_cap * elem_sz)
      else:
        PyByteArray_Resize(self.data_ba, new_cap * elem_sz)
      self.dptr = PyByteArray_AS_STRING(self.data_ba)
    elif self.kind == _K_BOOL:
      old_bb = (old_cap + 7) >> 3
      new_bb = (new_cap + 7) >> 3
      if self.data_ba is None:
        self.data_ba = PyByteArray_FromStringAndSize(NULL, new_bb)
      else:
        PyByteArray_Resize(self.data_ba, new_bb)
      self.dptr = PyByteArray_AS_STRING(self.data_ba)
      if new_bb > old_bb:
        memset(self.dptr + old_bb, 0, new_bb - old_bb)
    elif self.kind == _K_STRING or self.kind == _K_BINARY:
      if self.off_ba is None:
        self.off_ba = PyByteArray_FromStringAndSize(NULL, (new_cap + 1) * 4)
        self.offs = <int32_t*>PyByteArray_AS_STRING(self.off_ba)
        self.offs[0] = 0
        init_d = self.d_hint if self.d_hint >= 256 else new_cap * 32
        if init_d < 256:
          init_d = 256
        self.data_ba = PyByteArray_FromStringAndSize(NULL, init_d)
        self.dptr = PyByteArray_AS_STRING(self.data_ba)
        self.d_cap = init_d
      else:
        PyByteArray_Resize(self.off_ba, (new_cap + 1) * 4)
        self.offs = <int32_t*>PyByteArray_AS_STRING(self.off_ba)
    elif self.kind == _K_LIST:
      if self.off_ba is None:
        self.off_ba = PyByteArray_FromStringAndSize(NULL, (new_cap + 1) * 4)
        self.offs = <int32_t*>PyByteArray_AS_STRING(self.off_ba)
        self.offs[0] = 0
      else:
        PyByteArray_Resize(self.off_ba, (new_cap + 1) * 4)
        self.offs = <int32_t*>PyByteArray_AS_STRING(self.off_ba)
    # _K_STRUCT has no own data/offset buffers.
    if self.val_ba is not None:
      old_vb = (old_cap + 7) >> 3
      new_vb = (new_cap + 7) >> 3
      if new_vb > old_vb:
        PyByteArray_Resize(self.val_ba, new_vb)
        self.vptr = <uint8_t*>PyByteArray_AS_STRING(self.val_ba)
        memset(self.vptr + old_vb, 0xFF, new_vb - old_vb)
    self.cap = new_cap
    return 0

  cdef int append_null(self) except -1:
    cdef Py_ssize_t i, c, j
    cdef _ColBuilder ch
    if not self.nullable:
      return 0
    if self.count >= self.cap:
      self._ensure_row_cap()
    if self.kind == _K_STRUCT:
      for c in range(self.nchildren):
        ch = <_ColBuilder>PyList_GET_ITEM(self.children, c)
        if ch.append_null() == 0:
          for j in range(c):
            (<_ColBuilder>PyList_GET_ITEM(self.children, j)).pop_last()
          return 0
    i = self.count
    if self.val_ba is None:
      self.val_ba = _alloc_ones_bitmap(self.cap)
      self.vptr = <uint8_t*>PyByteArray_AS_STRING(self.val_ba)
    self.vptr[i >> 3] &= ~(1 << (i & 7))
    self.null_count += 1
    if (self.kind == _K_INT64 or self.kind == _K_FLOAT64 or
        self.kind == _K_TS_US or self.kind == _K_TS_MS or self.kind == _K_TS_S):
      (<int64_t*>self.dptr)[i] = 0
    elif self.kind == _K_INT32 or self.kind == _K_FLOAT32:
      (<int32_t*>self.dptr)[i] = 0
    elif self.kind == _K_STRING or self.kind == _K_BINARY:
      self.offs[i + 1] = <int32_t>self.d_pos
    elif self.kind == _K_LIST:
      self.offs[i + 1] = <int32_t>self.child.count
    self.count = i + 1
    return 1

  cdef int append_raw(self, PyObject *raw) except -1:
    cdef Py_ssize_t i, slen, new_cap, m, k, start_e, c, j
    cdef object v, tzi
    cdef const char *src
    cdef int overflow = 0
    cdef long long lv
    cdef double dv
    cdef int64_t days, secs
    cdef int us
    cdef _ColBuilder ch
    cdef PyObject *sub_raw
    if raw == NULL or raw == <PyObject*>None:
      return self.append_null()
    if self.count >= self.cap:
      self._ensure_row_cap()
    i = self.count
    v = <object>raw
    if self.kind == _K_STRING:
      if not PyUnicode_CheckExact(v):
        return 0
      src = _PyUnicode_AsUTF8AndSize_NoExc(v, &slen)
      if src == NULL:
        PyErr_Clear()
        return 0
      if self.d_pos + slen > 0x7FFFFFFF:
        return 0
      if self.d_pos + slen > self.d_cap:
        new_cap = self.d_cap * 2
        while new_cap < self.d_pos + slen:
          new_cap *= 2
        PyByteArray_Resize(self.data_ba, new_cap)
        self.dptr = PyByteArray_AS_STRING(self.data_ba)
        self.d_cap = new_cap
      if slen > 0:
        memcpy(self.dptr + self.d_pos, src, slen)
        self.d_pos += slen
      self.offs[i + 1] = <int32_t>self.d_pos
      self.count = i + 1
      return 1
    elif self.kind == _K_BINARY:
      if not PyBytes_CheckExact(v):
        return 0
      src = PyBytes_AS_STRING(v)
      slen = PyBytes_GET_SIZE(v)
      if self.d_pos + slen > 0x7FFFFFFF:
        return 0
      if self.d_pos + slen > self.d_cap:
        new_cap = self.d_cap * 2
        while new_cap < self.d_pos + slen:
          new_cap *= 2
        PyByteArray_Resize(self.data_ba, new_cap)
        self.dptr = PyByteArray_AS_STRING(self.data_ba)
        self.d_cap = new_cap
      if slen > 0:
        memcpy(self.dptr + self.d_pos, src, slen)
        self.d_pos += slen
      self.offs[i + 1] = <int32_t>self.d_pos
      self.count = i + 1
      return 1
    elif self.kind == _K_INT64:
      if not PyLong_CheckExact(v):
        return 0
      lv = PyLong_AsLongLongAndOverflow(v, &overflow)
      if overflow != 0:
        return 0
      (<int64_t*>self.dptr)[i] = <int64_t>lv
      self.count = i + 1
      return 1
    elif self.kind == _K_FLOAT64:
      if PyFloat_CheckExact(v):
        dv = PyFloat_AS_DOUBLE(v)
      elif PyLong_CheckExact(v):
        dv = _PyLong_AsDouble_NoExc(v)
        if dv == -1.0 and PyErr_Occurred():
          PyErr_Clear()
          return 0
      else:
        return 0
      (<double*>self.dptr)[i] = dv
      self.count = i + 1
      return 1
    elif self.kind == _K_BOOL:
      if v is True:
        (<uint8_t*>self.dptr)[i >> 3] |= (1 << (i & 7))
      elif v is not False:
        return 0
      self.count = i + 1
      return 1
    elif self.kind == _K_TS_US or self.kind == _K_TS_MS or self.kind == _K_TS_S:
      if not PyDateTime_CheckExact(v):
        return 0
      tzi = v.tzinfo
      if tzi is not None and tzi is not _UTC and tzi is not _ZI_UTC and tzi is not _ZI_ETC_UTC:
        return 0
      days = _days_from_civil(
          PyDateTime_GET_YEAR(v),
          PyDateTime_GET_MONTH(v),
          PyDateTime_GET_DAY(v))
      secs = (
          days * 86400 +
          PyDateTime_DATE_GET_HOUR(v) * 3600 +
          PyDateTime_DATE_GET_MINUTE(v) * 60 +
          PyDateTime_DATE_GET_SECOND(v))
      us = PyDateTime_DATE_GET_MICROSECOND(v)
      if self.kind == _K_TS_US:
        (<int64_t*>self.dptr)[i] = secs * 1000000 + us
      elif self.kind == _K_TS_MS:
        if us % 1000 != 0:
          return 0
        (<int64_t*>self.dptr)[i] = secs * 1000 + (us // 1000)
      else:
        if us != 0:
          return 0
        (<int64_t*>self.dptr)[i] = secs
      self.count = i + 1
      return 1
    elif self.kind == _K_LIST:
      if not PyList_CheckExact(v):
        return 0
      m = PyList_GET_SIZE(v)
      ch = self.child
      start_e = ch.count
      if start_e + m > 0x7FFFFFFF:
        return 0
      for k in range(m):
        if ch.append_raw(PyList_GET_ITEM(v, k)) == 0:
          while ch.count > start_e:
            ch.pop_last()
          return 0
      self.offs[i + 1] = <int32_t>ch.count
      self.count = i + 1
      return 1
    elif self.kind == _K_STRUCT:
      if not PyDict_CheckExact(v):
        return 0
      for c in range(self.nchildren):
        ch = <_ColBuilder>PyList_GET_ITEM(self.children, c)
        sub_raw = PyDict_GetItemWithError(v, ch.key)
        if sub_raw == NULL and PyErr_Occurred():
          PyErr_Clear()
          for j in range(c):
            (<_ColBuilder>PyList_GET_ITEM(self.children, j)).pop_last()
          return 0
        if ch.append_raw(sub_raw) == 0:
          for j in range(c):
            (<_ColBuilder>PyList_GET_ITEM(self.children, j)).pop_last()
          return 0
      self.count = i + 1
      return 1
    elif self.kind == _K_INT32:
      if not PyLong_CheckExact(v):
        return 0
      lv = PyLong_AsLongLongAndOverflow(v, &overflow)
      if overflow != 0 or lv < -2147483648LL or lv > 2147483647LL:
        return 0
      (<int32_t*>self.dptr)[i] = <int32_t>lv
      self.count = i + 1
      return 1
    elif self.kind == _K_FLOAT32:
      if PyFloat_CheckExact(v):
        dv = PyFloat_AS_DOUBLE(v)
      elif PyLong_CheckExact(v):
        dv = _PyLong_AsDouble_NoExc(v)
        if dv == -1.0 and PyErr_Occurred():
          PyErr_Clear()
          return 0
      else:
        return 0
      (<float*>self.dptr)[i] = <float>dv
      self.count = i + 1
      return 1
    return 0

  cdef void pop_last(self):
    cdef Py_ssize_t i, prev_end, c
    self.count -= 1
    i = self.count
    if self.vptr != NULL and ((self.vptr[i >> 3] >> (i & 7)) & 1) == 0:
      self.vptr[i >> 3] |= (1 << (i & 7))
      self.null_count -= 1
    if self.kind == _K_BOOL:
      (<uint8_t*>self.dptr)[i >> 3] &= ~(1 << (i & 7))
    elif self.kind == _K_STRING or self.kind == _K_BINARY:
      self.d_pos = self.offs[i]
    elif self.kind == _K_LIST:
      prev_end = self.offs[i]
      while self.child.count > prev_end:
        self.child.pop_last()
    elif self.kind == _K_STRUCT:
      for c in range(self.nchildren):
        (<_ColBuilder>PyList_GET_ITEM(self.children, c)).pop_last()

  cdef object finish(self):
    cdef Py_ssize_t n = self.count
    cdef Py_ssize_t nc = self.null_count
    cdef bytearray data_ba = self.data_ba
    cdef bytearray off_ba = self.off_ba
    cdef bytearray val_ba = self.val_ba
    cdef Py_ssize_t d_pos = self.d_pos
    cdef Py_ssize_t hint, c
    cdef object val_buf, arr, child_arr
    cdef list child_arrs

    # Detach buffers before handing to pa.py_buffer (zero-copy ownership).
    self.data_ba = None
    self.dptr = NULL
    self.off_ba = None
    self.offs = NULL
    self.val_ba = None
    self.vptr = NULL
    self.cap = 0
    self.count = 0
    self.null_count = 0
    self.d_cap = 0
    self.d_pos = 0

    if val_ba is not None:
      if nc == 0:
        val_ba = None
      else:
        PyByteArray_Resize(val_ba, (n + 7) >> 3)
    val_buf = pa.py_buffer(val_ba) if val_ba is not None else None

    if (self.kind == _K_INT64 or self.kind == _K_FLOAT64 or
        self.kind == _K_TS_US or self.kind == _K_TS_MS or self.kind == _K_TS_S):
      if data_ba is None:
        data_ba = PyByteArray_FromStringAndSize(NULL, 0)
      else:
        PyByteArray_Resize(data_ba, n * 8)
      return pa.Array.from_buffers(
          self.pa_type, n, [val_buf, pa.py_buffer(data_ba)], null_count=nc)
    elif self.kind == _K_INT32 or self.kind == _K_FLOAT32:
      if data_ba is None:
        data_ba = PyByteArray_FromStringAndSize(NULL, 0)
      else:
        PyByteArray_Resize(data_ba, n * 4)
      return pa.Array.from_buffers(
          self.pa_type, n, [val_buf, pa.py_buffer(data_ba)], null_count=nc)
    elif self.kind == _K_BOOL:
      if data_ba is None:
        data_ba = PyByteArray_FromStringAndSize(NULL, 0)
      else:
        PyByteArray_Resize(data_ba, (n + 7) >> 3)
      return pa.Array.from_buffers(
          self.pa_type, n, [val_buf, pa.py_buffer(data_ba)], null_count=nc)
    elif self.kind == _K_STRING or self.kind == _K_BINARY:
      if off_ba is None:
        off_ba = _alloc_zero_ba(4)
        data_ba = PyByteArray_FromStringAndSize(NULL, 0)
      else:
        PyByteArray_Resize(off_ba, (n + 1) * 4)
        PyByteArray_Resize(data_ba, d_pos)
        hint = d_pos + (d_pos >> 3)
        if hint > _MAX_VARLEN_HINT_BYTES:
          hint = _MAX_VARLEN_HINT_BYTES
        if hint > self.d_hint:
          self.d_hint = hint
      return pa.Array.from_buffers(
          self.pa_type,
          n,
          [val_buf, pa.py_buffer(off_ba), pa.py_buffer(data_ba)],
          null_count=nc)
    elif self.kind == _K_LIST:
      if off_ba is None:
        off_ba = _alloc_zero_ba(4)
      else:
        PyByteArray_Resize(off_ba, (n + 1) * 4)
      if self.child.count > self.child.initial_cap:
        hint = self.child.count + (self.child.count >> 3)
        if hint > 16 * 1024 * 1024:
          hint = 16 * 1024 * 1024
        self.child.initial_cap = hint
      child_arr = self.child.finish()
      return pa.Array.from_buffers(
          self.pa_type,
          n,
          [val_buf, pa.py_buffer(off_ba)],
          null_count=nc,
          children=[child_arr])
    elif self.kind == _K_STRUCT:
      child_arrs = []
      for c in range(self.nchildren):
        child_arrs.append((<_ColBuilder>PyList_GET_ITEM(self.children, c)).finish())
      return pa.Array.from_buffers(
          self.pa_type, n, [val_buf], null_count=nc, children=child_arrs)
    raise RuntimeError('Unsupported _ColBuilder kind')


cdef _ColBuilder _make_col_builder(
    object key, object pa_type, bint nullable, Py_ssize_t initial_cap):
  cdef _ColBuilder b = _ColBuilder()
  cdef _ColBuilder cb
  cdef object unit, vf, cf
  cdef Py_ssize_t nc, c
  cdef list cnames, cbuilders
  b.key = key
  b.pa_type = pa_type
  b.nullable = nullable
  b.initial_cap = initial_cap if initial_cap >= 16 else 16
  if pa.types.is_string(pa_type):
    b.kind = _K_STRING
  elif pa.types.is_binary(pa_type):
    b.kind = _K_BINARY
  elif pa.types.is_int64(pa_type):
    b.kind = _K_INT64
  elif pa.types.is_float64(pa_type):
    b.kind = _K_FLOAT64
  elif pa.types.is_boolean(pa_type):
    b.kind = _K_BOOL
  elif pa.types.is_timestamp(pa_type):
    if pa_type.tz is not None and pa_type.tz not in ('UTC', 'Etc/UTC'):
      return None
    unit = pa_type.unit
    if unit == 'us':
      b.kind = _K_TS_US
    elif unit == 'ms':
      b.kind = _K_TS_MS
    elif unit == 's':
      b.kind = _K_TS_S
    else:
      return None
  elif pa.types.is_list(pa_type):
    vf = pa_type.value_field
    cb = _make_col_builder(None, vf.type, vf.nullable, b.initial_cap * 4)
    if cb is None:
      return None
    b.kind = _K_LIST
    b.child = cb
  elif pa.types.is_struct(pa_type):
    nc = pa_type.num_fields
    cnames = [_sys.intern(pa_type.field(c).name) for c in range(nc)]
    if len(set(cnames)) != nc:
      return None
    cbuilders = []
    for c in range(nc):
      cf = pa_type.field(c)
      cb = _make_col_builder(cnames[c], cf.type, cf.nullable, b.initial_cap)
      if cb is None:
        return None
      cbuilders.append(cb)
    b.kind = _K_STRUCT
    b.children = cbuilders
    b.nchildren = nc
  elif pa.types.is_int32(pa_type):
    b.kind = _K_INT32
  elif pa.types.is_float32(pa_type):
    b.kind = _K_FLOAT32
  else:
    return None
  return b


cdef class ArrowRecordBatchBuilder:
  """Streams Python row dicts directly into Arrow C buffers without retaining them.

  Avoids accumulating thousands of live GC-tracked dicts/lists across a record
  batch, preventing repeated CPython cyclic-GC scans and cold-cache teardown
  while preserving full-sized ``pa.RecordBatch`` emission.
  """
  cdef object schema
  cdef list cols
  cdef Py_ssize_t ncols
  cdef public Py_ssize_t count

  def __cinit__(self, object schema, list cols):
    self.schema = schema
    self.cols = cols
    self.ncols = PyList_GET_SIZE(cols)
    self.count = 0

  cpdef Py_ssize_t append_row(self, object row) except -1:
    """Append one row dict. Returns new row count (>0), or 0 to fall back."""
    cdef Py_ssize_t c, j
    cdef _ColBuilder col
    cdef PyObject *raw
    if not PyDict_CheckExact(row):
      return 0
    for c in range(self.ncols):
      col = <_ColBuilder>PyList_GET_ITEM(self.cols, c)
      raw = PyDict_GetItemWithError(row, col.key)
      if raw == NULL and PyErr_Occurred():
        PyErr_Clear()
        for j in range(c):
          (<_ColBuilder>PyList_GET_ITEM(self.cols, j)).pop_last()
        return 0
      if col.append_raw(raw) == 0:
        for j in range(c):
          (<_ColBuilder>PyList_GET_ITEM(self.cols, j)).pop_last()
        return 0
    self.count += 1
    return self.count

  def finish(self):
    cdef list arrays = []
    cdef Py_ssize_t c
    if self.count == 0:
      return pa.RecordBatch.from_pylist([], schema=self.schema)
    for c in range(self.ncols):
      arrays.append((<_ColBuilder>PyList_GET_ITEM(self.cols, c)).finish())
    self.count = 0
    return pa.RecordBatch.from_arrays(arrays, schema=self.schema)


def make_record_batch_builder(
    object schema, list interned_names=None, Py_ssize_t initial_cap=1024):
  """Create an ``ArrowRecordBatchBuilder`` if all schema fields are supported."""
  cdef Py_ssize_t ncols = len(schema)
  if ncols == 0:
    return None
  cdef list names
  if interned_names is not None and PyList_GET_SIZE(interned_names) == ncols:
    names = interned_names
  else:
    names = [_sys.intern(name) for name in schema.names]
    if len(set(names)) != ncols:
      return None
  cdef list cols = []
  cdef Py_ssize_t c
  cdef object field
  cdef _ColBuilder cb
  for c in range(ncols):
    field = schema.field(c)
    cb = _make_col_builder(names[c], field.type, field.nullable, initial_cap)
    if cb is None:
      return None
    cols.append(cb)
  return ArrowRecordBatchBuilder(schema, cols)
