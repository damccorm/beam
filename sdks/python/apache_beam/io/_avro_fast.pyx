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

# cython: language_level=3, boundscheck=False, wraparound=False, cdivision=True

"""Schema-compiled Cython Avro binary encoder and decoder for common schemas.

Compiles a parsed Avro schema into a flat C-level descriptor tree once per file
or stream, eliminating per-field Python schema dictionary lookups and union type
matching. Unsupported Avro features (logical types, enums, fixed, non-nullable
or >2-branch unions, recursive schemas) return ``None`` from
:func:`compile_schema` so callers seamlessly fall back to ``fastavro``.
"""

import datetime as _py_datetime
import io
import os
import sys
import zlib

from cpython.bool cimport PyBool_Check
from cpython.bytes cimport PyBytes_AS_STRING, PyBytes_CheckExact, PyBytes_FromStringAndSize, PyBytes_GET_SIZE
from cpython.datetime cimport (
    PyDate_CheckExact,
    PyDateTime_CheckExact,
    PyDateTime_DATE_GET_HOUR,
    PyDateTime_DATE_GET_MICROSECOND,
    PyDateTime_DATE_GET_MINUTE,
    PyDateTime_DATE_GET_SECOND,
    PyDateTime_DATE_GET_TZINFO,
    PyDateTime_GET_DAY,
    PyDateTime_GET_MONTH,
    PyDateTime_GET_YEAR,
    date_new,
    datetime_new,
    import_datetime,
)
from cpython.dict cimport PyDict_CheckExact, PyDict_GetItemWithError, PyDict_New, PyDict_Next, PyDict_SetItem
from cpython.float cimport PyFloat_AsDouble, PyFloat_CheckExact, PyFloat_FromDouble
from cpython.list cimport PyList_CheckExact, PyList_GET_ITEM, PyList_GET_SIZE, PyList_New, PyList_SET_ITEM
from cpython.long cimport PyLong_AsLongLong, PyLong_CheckExact, PyLong_FromLongLong
from cpython.ref cimport Py_INCREF, PyObject
from cpython.tuple cimport PyTuple_CheckExact, PyTuple_GET_ITEM, PyTuple_GET_SIZE
from cpython.unicode cimport PyUnicode_AsUTF8AndSize, PyUnicode_CheckExact, PyUnicode_DecodeUTF8
from libc.stdint cimport int32_t, int64_t, uint8_t, uint64_t
from libc.stdlib cimport free, malloc, realloc
from libc.string cimport memcmp, memcpy

cdef extern from *:
  """
  #include <string.h>
  #ifdef BEAM_HAVE_ZLIB
  #include <zlib.h>
  typedef z_stream beam_z_stream;
  static int beam_deflate_init(beam_z_stream *s) {
    memset(s, 0, sizeof(*s));
    return deflateInit2(
        s, Z_DEFAULT_COMPRESSION, Z_DEFLATED, -15, 8, Z_DEFAULT_STRATEGY);
  }
  static int beam_deflate_reset(beam_z_stream *s) {
    return deflateReset(s);
  }
  static unsigned long beam_deflate_bound(beam_z_stream *s, unsigned long n) {
    return deflateBound(s, n);
  }
  static int beam_deflate_once(
      beam_z_stream *s,
      const unsigned char *src,
      unsigned long src_len,
      unsigned char *dst,
      unsigned long dst_cap,
      unsigned long *out_len) {
    int rc;
    s->next_in = (Bytef *)src;
    s->avail_in = (uInt)src_len;
    s->next_out = (Bytef *)dst;
    s->avail_out = (uInt)dst_cap;
    rc = deflate(s, Z_FINISH);
    *out_len = (unsigned long)s->total_out;
    return rc;
  }
  static void beam_deflate_end(beam_z_stream *s) {
    deflateEnd(s);
  }
  static int beam_inflate_init(beam_z_stream *s) {
    memset(s, 0, sizeof(*s));
    return inflateInit2(s, -15);
  }
  static int beam_inflate_reset(beam_z_stream *s) {
    return inflateReset(s);
  }
  static int beam_inflate_start(
      beam_z_stream *s,
      const unsigned char *src,
      unsigned long src_len,
      unsigned char *dst,
      unsigned long dst_cap,
      unsigned long *out_len,
      unsigned long *avail_out) {
    int rc;
    s->next_in = (Bytef *)src;
    s->avail_in = (uInt)src_len;
    s->next_out = (Bytef *)dst;
    s->avail_out = (uInt)dst_cap;
    rc = inflate(s, Z_FINISH);
    *out_len = (unsigned long)s->total_out;
    *avail_out = (unsigned long)s->avail_out;
    return rc;
  }
  static int beam_inflate_more(
      beam_z_stream *s,
      unsigned char *dst,
      unsigned long dst_avail,
      unsigned long *out_len,
      unsigned long *avail_out) {
    int rc;
    s->next_out = (Bytef *)dst;
    s->avail_out = (uInt)dst_avail;
    rc = inflate(s, Z_FINISH);
    *out_len = (unsigned long)s->total_out;
    *avail_out = (unsigned long)s->avail_out;
    return rc;
  }
  static void beam_inflate_end(beam_z_stream *s) {
    inflateEnd(s);
  }
  #define BEAM_Z_OK Z_OK
  #define BEAM_Z_STREAM_END Z_STREAM_END
  #define BEAM_Z_BUF_ERROR Z_BUF_ERROR
  #define BEAM_ZLIB_ENABLED 1
  #else
  typedef struct { int _unused; } beam_z_stream;
  static int beam_deflate_init(beam_z_stream *s) { (void)s; return -1; }
  static int beam_deflate_reset(beam_z_stream *s) { (void)s; return -1; }
  static unsigned long beam_deflate_bound(beam_z_stream *s, unsigned long n) {
    (void)s; (void)n; return 0;
  }
  static int beam_deflate_once(
      beam_z_stream *s,
      const unsigned char *src,
      unsigned long src_len,
      unsigned char *dst,
      unsigned long dst_cap,
      unsigned long *out_len) {
    (void)s; (void)src; (void)src_len; (void)dst; (void)dst_cap;
    *out_len = 0;
    return -1;
  }
  static void beam_deflate_end(beam_z_stream *s) { (void)s; }
  static int beam_inflate_init(beam_z_stream *s) { (void)s; return -1; }
  static int beam_inflate_reset(beam_z_stream *s) { (void)s; return -1; }
  static int beam_inflate_start(
      beam_z_stream *s,
      const unsigned char *src,
      unsigned long src_len,
      unsigned char *dst,
      unsigned long dst_cap,
      unsigned long *out_len,
      unsigned long *avail_out) {
    (void)s; (void)src; (void)src_len; (void)dst; (void)dst_cap;
    *out_len = 0; *avail_out = 0;
    return -1;
  }
  static int beam_inflate_more(
      beam_z_stream *s,
      unsigned char *dst,
      unsigned long dst_avail,
      unsigned long *out_len,
      unsigned long *avail_out) {
    (void)s; (void)dst; (void)dst_avail;
    *out_len = 0; *avail_out = 0;
    return -1;
  }
  static void beam_inflate_end(beam_z_stream *s) { (void)s; }
  #define BEAM_Z_OK 0
  #define BEAM_Z_STREAM_END 1
  #define BEAM_Z_BUF_ERROR (-5)
  #define BEAM_ZLIB_ENABLED 0
  #endif
  """
  ctypedef struct beam_z_stream:
    pass
  int beam_deflate_init(beam_z_stream *s) nogil
  int beam_deflate_reset(beam_z_stream *s) nogil
  unsigned long beam_deflate_bound(beam_z_stream *s, unsigned long n) nogil
  int beam_deflate_once(
      beam_z_stream *s,
      const unsigned char *src,
      unsigned long src_len,
      unsigned char *dst,
      unsigned long dst_cap,
      unsigned long *out_len) nogil
  void beam_deflate_end(beam_z_stream *s) nogil
  int beam_inflate_init(beam_z_stream *s) nogil
  int beam_inflate_reset(beam_z_stream *s) nogil
  int beam_inflate_start(
      beam_z_stream *s,
      const unsigned char *src,
      unsigned long src_len,
      unsigned char *dst,
      unsigned long dst_cap,
      unsigned long *out_len,
      unsigned long *avail_out) nogil
  int beam_inflate_more(
      beam_z_stream *s,
      unsigned char *dst,
      unsigned long dst_avail,
      unsigned long *out_len,
      unsigned long *avail_out) nogil
  void beam_inflate_end(beam_z_stream *s) nogil
  int BEAM_Z_OK
  int BEAM_Z_STREAM_END
  int BEAM_Z_BUF_ERROR
  int BEAM_ZLIB_ENABLED

HAS_ZLIB_DEFLATE = bool(BEAM_ZLIB_ENABLED)

import_datetime()

cdef object _UTC = _py_datetime.timezone.utc
cdef object _EPOCH_UTC = _py_datetime.datetime(1970, 1, 1, tzinfo=_UTC)
cdef object _TIMEDELTA = _py_datetime.timedelta
cdef object _DATE_FROMORDINAL = _py_datetime.date.fromordinal

cdef int K_NULL = 0
cdef int K_BOOL = 1
cdef int K_INT = 2
cdef int K_LONG = 3
cdef int K_FLOAT = 4
cdef int K_DOUBLE = 5
cdef int K_STRING = 6
cdef int K_BYTES = 7
cdef int K_ARRAY = 8
cdef int K_MAP = 9
cdef int K_RECORD = 10
cdef int K_OPT_NULL_FIRST = 11     # ["null", T]
cdef int K_OPT_NULL_SECOND = 12    # [T, "null"]
cdef int K_TIMESTAMP_MICROS = 13   # long + logicalType: timestamp-micros
cdef int K_TIMESTAMP_MILLIS = 14   # long + logicalType: timestamp-millis
cdef int K_DATE = 15               # int  + logicalType: date

cdef int64_t INT32_MIN = -2147483648
cdef int64_t INT32_MAX = 2147483647
cdef int MAX_DEPTH = 64


cdef inline int64_t _days_from_civil(int y, int m, int d) noexcept nogil:
  cdef int64_t yr = y - (1 if m <= 2 else 0)
  cdef int64_t era = (yr if yr >= 0 else yr - 399) // 400
  cdef int64_t yoe = yr - era * 400
  cdef int64_t doy = (153 * (m + (-3 if m > 2 else 9)) + 2) // 5 + d - 1
  cdef int64_t doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
  return era * 146097 + doe - 719468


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


class _FastEncodeFallback(Exception):
  """Internal sentinel raised when a value needs fastavro fallback encoding."""


cdef class AvroByteBuffer:
  """Growable C byte buffer for fast Avro binary serialization."""
  cdef uint8_t *data
  cdef Py_ssize_t pos
  cdef Py_ssize_t cap

  def __cinit__(self, Py_ssize_t initial_cap=65536):
    if initial_cap < 1024:
      initial_cap = 1024
    self.data = <uint8_t*>malloc(initial_cap)
    if self.data == NULL:
      raise MemoryError()
    self.pos = 0
    self.cap = initial_cap

  def __dealloc__(self):
    if self.data != NULL:
      free(self.data)
      self.data = NULL

  cdef inline void ensure(self, Py_ssize_t need) except *:
    cdef Py_ssize_t new_cap
    cdef uint8_t *new_data
    if self.pos + need > self.cap:
      new_cap = self.cap * 2
      while new_cap < self.pos + need:
        new_cap *= 2
      new_data = <uint8_t*>realloc(self.data, new_cap)
      if new_data == NULL:
        raise MemoryError()
      self.data = new_data
      self.cap = new_cap

  cdef inline void write_varint(self, int64_t val) except *:
    cdef uint64_t u = (<uint64_t>val << 1) ^ (<uint64_t>(val >> 63))
    self.ensure(10)
    cdef uint8_t *p = self.data + self.pos
    while (u & ~(<uint64_t>0x7F)) != 0:
      p[0] = <uint8_t>((u & 0x7F) | 0x80)
      p += 1
      u >>= 7
    p[0] = <uint8_t>u
    p += 1
    self.pos = p - self.data

  cdef inline void write_raw(self, const uint8_t *src, Py_ssize_t n) except *:
    if n > 0:
      self.ensure(n)
      memcpy(self.data + self.pos, src, n)
      self.pos += n

  @property
  def size(self):
    return self.pos

  def reset(self):
    self.pos = 0

  def get_bytes(self):
    return PyBytes_FromStringAndSize(<const char*>self.data, self.pos)


cdef class AvroSchemaSpec:
  """Pre-compiled Cython node representing a parsed Avro schema."""
  cdef public int kind
  cdef public object name
  cdef public bint has_default
  cdef public object default_val
  cdef public AvroSchemaSpec child
  cdef public list fields

  def __init__(
      self,
      int kind,
      object name=None,
      bint has_default=False,
      object default_val=None,
      AvroSchemaSpec child=None,
      list fields=None):
    self.kind = kind
    self.name = name
    self.has_default = has_default
    self.default_val = default_val
    self.child = child
    self.fields = fields


def _compile_node(schema, named_schemas, active_records, depth):
  if depth > MAX_DEPTH:
    return None
  if isinstance(schema, str):
    if schema == 'null':
      return AvroSchemaSpec(K_NULL)
    elif schema == 'boolean':
      return AvroSchemaSpec(K_BOOL)
    elif schema == 'int':
      return AvroSchemaSpec(K_INT)
    elif schema == 'long':
      return AvroSchemaSpec(K_LONG)
    elif schema == 'float':
      return AvroSchemaSpec(K_FLOAT)
    elif schema == 'double':
      return AvroSchemaSpec(K_DOUBLE)
    elif schema == 'string':
      return AvroSchemaSpec(K_STRING)
    elif schema == 'bytes':
      return AvroSchemaSpec(K_BYTES)
    elif schema in named_schemas:
      return _compile_node(
          named_schemas[schema], named_schemas, active_records, depth + 1)
    return None

  if isinstance(schema, list):
    if len(schema) == 2:
      b0, b1 = schema[0], schema[1]
      if b0 == 'null' and b1 != 'null':
        sub = _compile_node(b1, named_schemas, active_records, depth + 1)
        if sub is None:
          return None
        return AvroSchemaSpec(K_OPT_NULL_FIRST, child=sub)
      elif b1 == 'null' and b0 != 'null':
        sub = _compile_node(b0, named_schemas, active_records, depth + 1)
        if sub is None:
          return None
        return AvroSchemaSpec(K_OPT_NULL_SECOND, child=sub)
    return None

  if isinstance(schema, dict):
    lt = schema.get('logicalType')
    t = schema.get('type')
    if lt is not None:
      if lt == 'timestamp-micros' and t == 'long':
        return AvroSchemaSpec(K_TIMESTAMP_MICROS)
      elif lt == 'timestamp-millis' and t == 'long':
        return AvroSchemaSpec(K_TIMESTAMP_MILLIS)
      elif lt == 'date' and t == 'int':
        return AvroSchemaSpec(K_DATE)
      return None
    if isinstance(t, str) and t in (
        'null', 'boolean', 'int', 'long', 'float', 'double', 'string', 'bytes'):
      return _compile_node(t, named_schemas, active_records, depth + 1)
    if t == 'array':
      sub = _compile_node(
          schema['items'], named_schemas, active_records, depth + 1)
      if sub is None:
        return None
      return AvroSchemaSpec(K_ARRAY, child=sub)
    if t == 'map':
      sub = _compile_node(
          schema['values'], named_schemas, active_records, depth + 1)
      if sub is None:
        return None
      return AvroSchemaSpec(K_MAP, child=sub)
    if t == 'record':
      rec_name = schema.get('name')
      if rec_name is not None:
        if rec_name in active_records:
          return None  # recursive schema: fall back to fastavro
        active_records.add(rec_name)
        named_schemas[rec_name] = schema
      try:
        compiled_fields = []
        for fld in schema.get('fields', ()):
          fspec = _compile_node(
              fld['type'], named_schemas, active_records, depth + 1)
          if fspec is None:
            return None
          has_def = 'default' in fld
          def_val = fld.get('default') if has_def else None
          compiled_fields.append(
              AvroSchemaSpec(
                  fspec.kind,
                  name=sys.intern(fld['name']),
                  has_default=has_def,
                  default_val=def_val,
                  child=fspec.child,
                  fields=fspec.fields))
        return AvroSchemaSpec(K_RECORD, fields=compiled_fields)
      finally:
        if rec_name is not None:
          active_records.discard(rec_name)
    return None

  return None


def compile_schema(parsed_schema):
  """Compile a fastavro-parsed schema into an AvroSchemaSpec, or None."""
  if not isinstance(parsed_schema, dict) or parsed_schema.get('type') != 'record':
    return None
  named = {}
  # fastavro.parse_schema attaches __named_schemas on the root dict.
  ns = parsed_schema.get('__named_schemas')
  if isinstance(ns, dict):
    named.update(ns)
  return _compile_node(parsed_schema, named, set(), 0)


cdef inline void _enc_val(AvroByteBuffer b, AvroSchemaSpec s, object v) except *:
  cdef int k = s.kind
  cdef const char *utf8
  cdef Py_ssize_t slen, i, n, dict_pos
  cdef int64_t lv
  cdef double dv
  cdef float fv
  cdef AvroSchemaSpec fld
  cdef PyObject *raw
  cdef PyObject *pk
  cdef PyObject *pv

  if k == K_OPT_NULL_FIRST:
    if v is None:
      b.ensure(1)
      b.data[b.pos] = 0
      b.pos += 1
      return
    b.ensure(1)
    b.data[b.pos] = 2  # zigzag(1)
    b.pos += 1
    _enc_val(b, s.child, v)
    return

  if k == K_OPT_NULL_SECOND:
    if v is None:
      b.ensure(1)
      b.data[b.pos] = 2  # zigzag(1)
      b.pos += 1
      return
    b.ensure(1)
    b.data[b.pos] = 0  # zigzag(0)
    b.pos += 1
    _enc_val(b, s.child, v)
    return

  if k == K_STRING:
    if not PyUnicode_CheckExact(v):
      raise _FastEncodeFallback()
    utf8 = PyUnicode_AsUTF8AndSize(v, &slen)
    if utf8 == NULL:
      raise _FastEncodeFallback()
    b.write_varint(slen)
    b.write_raw(<const uint8_t*>utf8, slen)
    return

  if k == K_LONG:
    if not PyLong_CheckExact(v):
      raise _FastEncodeFallback()
    lv = PyLong_AsLongLong(v)
    if lv == -1 and PyErr_Occurred():
      PyErr_Clear()
      raise _FastEncodeFallback()
    b.write_varint(lv)
    return

  if k == K_INT:
    if not PyLong_CheckExact(v):
      raise _FastEncodeFallback()
    lv = PyLong_AsLongLong(v)
    if (lv == -1 and PyErr_Occurred()) or lv < INT32_MIN or lv > INT32_MAX:
      PyErr_Clear()
      raise _FastEncodeFallback()
    b.write_varint(lv)
    return

  if k == K_DOUBLE:
    if PyFloat_CheckExact(v):
      dv = PyFloat_AsDouble(v)
    elif PyLong_CheckExact(v):
      dv = <double>PyFloat_AsDouble(v)
      if dv == -1.0 and PyErr_Occurred():
        PyErr_Clear()
        raise _FastEncodeFallback()
    else:
      raise _FastEncodeFallback()
    b.ensure(8)
    memcpy(b.data + b.pos, &dv, 8)
    b.pos += 8
    return

  if k == K_FLOAT:
    if PyFloat_CheckExact(v) or PyLong_CheckExact(v):
      fv = <float>PyFloat_AsDouble(v)
      if fv == -1.0 and PyErr_Occurred():
        PyErr_Clear()
        raise _FastEncodeFallback()
    else:
      raise _FastEncodeFallback()
    b.ensure(4)
    memcpy(b.data + b.pos, &fv, 4)
    b.pos += 4
    return

  if k == K_BOOL:
    if not PyBool_Check(v):
      raise _FastEncodeFallback()
    b.ensure(1)
    b.data[b.pos] = 1 if v else 0
    b.pos += 1
    return

  if k == K_BYTES:
    if not PyBytes_CheckExact(v):
      raise _FastEncodeFallback()
    slen = PyBytes_GET_SIZE(v)
    b.write_varint(slen)
    b.write_raw(<const uint8_t*>PyBytes_AS_STRING(v), slen)
    return

  if k == K_NULL:
    if v is not None:
      raise _FastEncodeFallback()
    return

  if k == K_ARRAY:
    if PyList_CheckExact(v):
      n = PyList_GET_SIZE(v)
      if n > 0:
        b.write_varint(n)
        for i in range(n):
          _enc_val(b, s.child, <object>PyList_GET_ITEM(v, i))
      b.ensure(1)
      b.data[b.pos] = 0
      b.pos += 1
      return
    elif PyTuple_CheckExact(v):
      n = PyTuple_GET_SIZE(v)
      if n > 0:
        b.write_varint(n)
        for i in range(n):
          _enc_val(b, s.child, <object>PyTuple_GET_ITEM(v, i))
      b.ensure(1)
      b.data[b.pos] = 0
      b.pos += 1
      return
    raise _FastEncodeFallback()

  if k == K_TIMESTAMP_MICROS:
    if PyDateTime_CheckExact(v) and PyDateTime_DATE_GET_TZINFO(v) == <PyObject*>_UTC:
      lv = (
          (_days_from_civil(
              PyDateTime_GET_YEAR(v),
              PyDateTime_GET_MONTH(v),
              PyDateTime_GET_DAY(v)) * 86400
           + PyDateTime_DATE_GET_HOUR(v) * 3600
           + PyDateTime_DATE_GET_MINUTE(v) * 60
           + PyDateTime_DATE_GET_SECOND(v)) * 1000000
          + PyDateTime_DATE_GET_MICROSECOND(v))
      b.write_varint(lv)
      return
    if PyLong_CheckExact(v):
      lv = PyLong_AsLongLong(v)
      if lv == -1 and PyErr_Occurred():
        PyErr_Clear()
        raise _FastEncodeFallback()
      b.write_varint(lv)
      return
    raise _FastEncodeFallback()

  if k == K_TIMESTAMP_MILLIS:
    if PyDateTime_CheckExact(v) and PyDateTime_DATE_GET_TZINFO(v) == <PyObject*>_UTC:
      lv = (
          (_days_from_civil(
              PyDateTime_GET_YEAR(v),
              PyDateTime_GET_MONTH(v),
              PyDateTime_GET_DAY(v)) * 86400
           + PyDateTime_DATE_GET_HOUR(v) * 3600
           + PyDateTime_DATE_GET_MINUTE(v) * 60
           + PyDateTime_DATE_GET_SECOND(v)) * 1000
          + (PyDateTime_DATE_GET_MICROSECOND(v) // 1000))
      b.write_varint(lv)
      return
    if PyLong_CheckExact(v):
      lv = PyLong_AsLongLong(v)
      if lv == -1 and PyErr_Occurred():
        PyErr_Clear()
        raise _FastEncodeFallback()
      b.write_varint(lv)
      return
    raise _FastEncodeFallback()

  if k == K_DATE:
    if PyDate_CheckExact(v):
      lv = _days_from_civil(
          PyDateTime_GET_YEAR(v),
          PyDateTime_GET_MONTH(v),
          PyDateTime_GET_DAY(v))
      b.write_varint(lv)
      return
    if PyLong_CheckExact(v):
      lv = PyLong_AsLongLong(v)
      if (lv == -1 and PyErr_Occurred()) or lv < INT32_MIN or lv > INT32_MAX:
        PyErr_Clear()
        raise _FastEncodeFallback()
      b.write_varint(lv)
      return
    raise _FastEncodeFallback()

  if k == K_MAP:
    if not PyDict_CheckExact(v):
      raise _FastEncodeFallback()
    n = len(v)
    if n > 0:
      b.write_varint(n)
      dict_pos = 0
      while PyDict_Next(v, &dict_pos, &pk, &pv):
        if not PyUnicode_CheckExact(<object>pk):
          raise _FastEncodeFallback()
        utf8 = PyUnicode_AsUTF8AndSize(<object>pk, &slen)
        if utf8 == NULL:
          raise _FastEncodeFallback()
        b.write_varint(slen)
        b.write_raw(<const uint8_t*>utf8, slen)
        _enc_val(b, s.child, <object>pv)
    b.ensure(1)
    b.data[b.pos] = 0
    b.pos += 1
    return

  if k == K_RECORD:
    if not PyDict_CheckExact(v):
      raise _FastEncodeFallback()
    n = PyList_GET_SIZE(s.fields)
    for i in range(n):
      fld = <AvroSchemaSpec>PyList_GET_ITEM(s.fields, i)
      raw = PyDict_GetItemWithError(v, fld.name)
      if raw != NULL:
        _enc_val(b, fld, <object>raw)
      elif PyErr_Occurred():
        PyErr_Clear()
        raise _FastEncodeFallback()
      elif fld.has_default:
        _enc_val(b, fld, fld.default_val)
      elif fld.kind == K_OPT_NULL_FIRST or fld.kind == K_OPT_NULL_SECOND or fld.kind == K_NULL:
        _enc_val(b, fld, None)
      else:
        raise _FastEncodeFallback()
    return

  raise _FastEncodeFallback()


cdef extern from "Python.h":
  PyObject* PyErr_Occurred()
  void PyErr_Clear()


cdef inline int64_t _dec_varint(const uint8_t **pp, const uint8_t *end) except? -1:
  cdef const uint8_t *p = pp[0]
  if p >= end:
    raise EOFError("Unexpected EOF reading Avro varint")
  cdef uint64_t b = p[0]
  p += 1
  cdef uint64_t n = b & 0x7F
  cdef int shift = 7
  while b & 0x80:
    if p >= end or shift >= 64:
      raise EOFError("Truncated or malformed Avro varint")
    b = p[0]
    p += 1
    n |= (b & 0x7F) << shift
    shift += 7
  pp[0] = p
  return <int64_t>((n >> 1) ^ -(<int64_t>(n & 1)))


cdef inline object _dec_val(const uint8_t **pp, const uint8_t *end, AvroSchemaSpec s):
  cdef int k = s.kind
  cdef int64_t n, idx, days, rem, sec_of_day
  cdef int cy, cm, cd, hh, mm, ss, us
  cdef Py_ssize_t i, nf
  cdef double dv
  cdef float fv
  cdef list arr
  cdef dict rec, mp
  cdef object item, key
  cdef AvroSchemaSpec fld

  if k == K_OPT_NULL_FIRST:
    idx = _dec_varint(pp, end)
    if idx == 0:
      return None
    if idx != 1:
      raise ValueError(f"Invalid Avro union index {idx}")
    return _dec_val(pp, end, s.child)

  if k == K_OPT_NULL_SECOND:
    idx = _dec_varint(pp, end)
    if idx == 1:
      return None
    if idx != 0:
      raise ValueError(f"Invalid Avro union index {idx}")
    return _dec_val(pp, end, s.child)

  if k == K_STRING:
    n = _dec_varint(pp, end)
    if n < 0 or n > end - pp[0]:
      raise EOFError("Truncated Avro string")
    item = PyUnicode_DecodeUTF8(<const char*>pp[0], n, "strict")
    pp[0] += n
    return item

  if k == K_LONG or k == K_INT:
    return PyLong_FromLongLong(_dec_varint(pp, end))

  if k == K_DOUBLE:
    if end - pp[0] < 8:
      raise EOFError("Truncated Avro double")
    memcpy(&dv, pp[0], 8)
    pp[0] += 8
    return PyFloat_FromDouble(dv)

  if k == K_FLOAT:
    if end - pp[0] < 4:
      raise EOFError("Truncated Avro float")
    memcpy(&fv, pp[0], 4)
    pp[0] += 4
    return PyFloat_FromDouble(<double>fv)

  if k == K_BOOL:
    if pp[0] >= end:
      raise EOFError("Truncated Avro boolean")
    item = True if pp[0][0] != 0 else False
    pp[0] += 1
    return item

  if k == K_BYTES:
    n = _dec_varint(pp, end)
    if n < 0 or n > end - pp[0]:
      raise EOFError("Truncated Avro bytes")
    item = PyBytes_FromStringAndSize(<const char*>pp[0], n)
    pp[0] += n
    return item

  if k == K_TIMESTAMP_MICROS:
    n = _dec_varint(pp, end)
    days = n // 86400000000
    rem = n % 86400000000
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
      return datetime_new(cy, cm, cd, hh, mm, ss, us, _UTC)
    return _EPOCH_UTC + _TIMEDELTA(microseconds=n)

  if k == K_TIMESTAMP_MILLIS:
    n = _dec_varint(pp, end)
    days = n // 86400000
    rem = n % 86400000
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
      return datetime_new(cy, cm, cd, hh, mm, ss, us, _UTC)
    return _EPOCH_UTC + _TIMEDELTA(microseconds=n * 1000)

  if k == K_DATE:
    n = _dec_varint(pp, end)
    _civil_from_days(n, &cy, &cm, &cd)
    if 1 <= cy <= 9999:
      return date_new(cy, cm, cd)
    return _DATE_FROMORDINAL(n + 719163)

  if k == K_NULL:
    return None

  if k == K_ARRAY:
    arr = []
    n = _dec_varint(pp, end)
    while n != 0:
      if n < 0:
        n = -n
        _dec_varint(pp, end)  # byte size of block
      for i in range(n):
        arr.append(_dec_val(pp, end, s.child))
      n = _dec_varint(pp, end)
    return arr

  if k == K_MAP:
    mp = PyDict_New()
    n = _dec_varint(pp, end)
    while n != 0:
      if n < 0:
        n = -n
        _dec_varint(pp, end)  # byte size of block
      for i in range(n):
        idx = _dec_varint(pp, end)
        if idx < 0 or idx > end - pp[0]:
          raise EOFError("Truncated Avro map key")
        key = PyUnicode_DecodeUTF8(<const char*>pp[0], idx, "strict")
        pp[0] += idx
        item = _dec_val(pp, end, s.child)
        PyDict_SetItem(mp, key, item)
      n = _dec_varint(pp, end)
    return mp

  if k == K_RECORD:
    rec = PyDict_New()
    nf = PyList_GET_SIZE(s.fields)
    for i in range(nf):
      fld = <AvroSchemaSpec>PyList_GET_ITEM(s.fields, i)
      item = _dec_val(pp, end, fld)
      PyDict_SetItem(rec, fld.name, item)
    return rec

  raise ValueError(f"Unsupported Avro schema kind {k}")


cdef inline list _decode_records_ptr(
    const uint8_t *p, Py_ssize_t nbytes, AvroSchemaSpec spec, Py_ssize_t count):
  if nbytes == 0 or count == 0:
    return []
  cdef const uint8_t *end = p + nbytes
  cdef list out
  cdef Py_ssize_t i
  cdef object item
  if count > 0:
    out = PyList_New(count)
    for i in range(count):
      item = _dec_val(&p, end, spec)
      Py_INCREF(item)
      PyList_SET_ITEM(out, i, item)
    return out
  else:
    out = []
    while p < end:
      out.append(_dec_val(&p, end, spec))
    return out


def decode_records(const uint8_t[::1] raw, AvroSchemaSpec spec, Py_ssize_t count=-1):
  """Decode Avro binary records from a contiguous byte buffer / memoryview."""
  cdef Py_ssize_t nbytes = raw.shape[0]
  if nbytes == 0 or count == 0:
    return []
  return _decode_records_ptr(&raw[0], nbytes, spec, count)


cdef class FastAvroBufferBlockReader:
  """Zero-copy Avro OCF block reader over an in-memory ``bytes`` buffer.

  Reuses a single raw-deflate ``z_stream`` via ``inflateReset`` (``nogil``) and
  a reusable C output buffer, avoiding per-block ``fastavro.Block``,
  ``io.BytesIO``, ``zlib.decompress`` (``inflateInit2``/``inflateEnd``), and
  ``memoryview`` allocations.
  """
  cdef bytes _raw
  cdef const uint8_t *_base
  cdef Py_ssize_t _raw_len
  cdef bytes _sync_marker
  cdef const uint8_t *_sync_ptr
  cdef AvroSchemaSpec _spec
  cdef bint _is_deflate
  cdef bint _zinit
  cdef beam_z_stream _zstrm
  cdef uint8_t *_out_buf
  cdef size_t _out_cap

  def __cinit__(
      self, bytes raw, bytes sync_marker, str codec, AvroSchemaSpec spec):
    if PyBytes_GET_SIZE(sync_marker) != 16:
      raise ValueError("Avro sync marker must be 16 bytes")
    self._raw = raw
    self._base = <const uint8_t*>PyBytes_AS_STRING(raw)
    self._raw_len = PyBytes_GET_SIZE(raw)
    self._sync_marker = sync_marker
    self._sync_ptr = <const uint8_t*>PyBytes_AS_STRING(sync_marker)
    self._spec = spec
    self._out_buf = NULL
    self._out_cap = 0
    self._zinit = False
    if codec == 'null':
      self._is_deflate = False
    elif codec == 'deflate':
      if not BEAM_ZLIB_ENABLED:
        raise ValueError("zlib inflate not enabled in _avro_fast")
      if beam_inflate_init(&self._zstrm) != BEAM_Z_OK:
        raise RuntimeError("inflateInit2 failed")
      self._zinit = True
      self._is_deflate = True
    else:
      raise ValueError(f"Unsupported codec for FastAvroBufferBlockReader: {codec}")

  def __dealloc__(self):
    if self._zinit:
      beam_inflate_end(&self._zstrm)
      self._zinit = False
    if self._out_buf != NULL:
      free(self._out_buf)
      self._out_buf = NULL

  def read_next_block(self, Py_ssize_t offset):
    """Read, verify, decompress, and decode the block starting at ``offset``.

    Returns ``(records_list, next_block_offset)``.
    """
    if offset < 0 or offset >= self._raw_len:
      raise EOFError("Offset past end of Avro buffer")
    cdef const uint8_t *p = self._base + offset
    cdef const uint8_t *end = self._base + self._raw_len
    cdef int64_t num_records = _dec_varint(&p, end)
    cdef int64_t block_size = _dec_varint(&p, end)
    if num_records < 0 or block_size < 0:
      raise ValueError("Invalid negative Avro block header")
    cdef Py_ssize_t rem = end - p
    if rem < 16 or block_size > rem - 16:
      raise EOFError("Truncated Avro block")
    cdef Py_ssize_t bsz = <Py_ssize_t>block_size
    if memcmp(p + bsz, self._sync_ptr, 16) != 0:
      raise ValueError("expected sync marker")
    cdef Py_ssize_t next_offset = (p - self._base) + bsz + 16
    if num_records == 0:
      return ([], next_offset)
    if not self._is_deflate:
      return (
          _decode_records_ptr(p, bsz, self._spec, <Py_ssize_t>num_records),
          next_offset)

    cdef size_t init_cap
    cdef size_t new_cap
    cdef uint8_t *tmp
    cdef unsigned long out_len = 0
    cdef unsigned long avail_out = 0
    cdef int rc
    if self._out_buf == NULL:
      init_cap = <size_t>bsz * 4
      if init_cap < 262144:
        init_cap = 262144
      elif init_cap > 16777216:
        init_cap = 16777216 if <size_t>bsz < 16777216 else <size_t>bsz
      self._out_buf = <uint8_t*>malloc(init_cap)
      if self._out_buf == NULL:
        raise MemoryError()
      self._out_cap = init_cap

    with nogil:
      rc = beam_inflate_reset(&self._zstrm)
      if rc == BEAM_Z_OK:
        rc = beam_inflate_start(
            &self._zstrm,
            p,
            <unsigned long>bsz,
            self._out_buf,
            <unsigned long>self._out_cap,
            &out_len,
            &avail_out)
    while (rc == BEAM_Z_OK or rc == BEAM_Z_BUF_ERROR) and avail_out == 0:
      if self._out_cap >= 268435456:
        raise ValueError("Avro deflate block exceeds 256 MiB safety limit")
      new_cap = self._out_cap * 2
      tmp = <uint8_t*>realloc(self._out_buf, new_cap)
      if tmp == NULL:
        raise MemoryError()
      self._out_buf = tmp
      self._out_cap = new_cap
      with nogil:
        rc = beam_inflate_more(
            &self._zstrm,
            self._out_buf + out_len,
            <unsigned long>(self._out_cap - out_len),
            &out_len,
            &avail_out)
    if rc != BEAM_Z_STREAM_END:
      raise ValueError(f"zlib inflate failed with code {rc}")
    return (
        _decode_records_ptr(
            self._out_buf, <Py_ssize_t>out_len, self._spec, <Py_ssize_t>num_records),
        next_offset)


cdef inline int _write_varint_into(uint8_t *dst, int64_t val) noexcept nogil:
  cdef uint64_t u = (<uint64_t>val << 1) ^ (<uint64_t>(val >> 63))
  cdef int n = 0
  while (u & ~(<uint64_t>0x7F)) != 0:
    dst[n] = <uint8_t>((u & 0x7F) | 0x80)
    n += 1
    u >>= 7
  dst[n] = <uint8_t>u
  return n + 1


cdef inline bytes _encode_varint_bytes(int64_t val):
  cdef uint8_t tmp[10]
  cdef int n = _write_varint_into(tmp, val)
  return PyBytes_FromStringAndSize(<const char*>tmp, n)


cdef class FastAvroBlockWriter:
  """High-speed Avro OCF block writer backed by compiled Cython encoding.

  Uses ``fastavro.write.Writer`` once at construction to emit the standard OCF
  header with an explicit 16-byte ``sync_marker``, then encodes records directly
  into a C byte buffer and writes framed OCF blocks (``null`` or ``deflate``)
  to ``file_handle``. Records requiring fallback are seamlessly delegated to
  ``fastavro.schemaless_writer``.
  """
  cdef object _file_handle
  cdef object _parsed_schema
  cdef str _codec
  cdef Py_ssize_t _sync_interval
  cdef bytes _sync_marker
  cdef AvroSchemaSpec _spec
  cdef AvroByteBuffer _buf
  cdef Py_ssize_t _block_count
  cdef object _schemaless_writer
  cdef beam_z_stream _zstrm
  cdef bint _zstrm_init
  cdef uint8_t *_comp_buf
  cdef Py_ssize_t _comp_cap

  def __cinit__(self, *args, **kwargs):
    self._zstrm_init = False
    self._comp_buf = NULL
    self._comp_cap = 0

  def __dealloc__(self):
    if self._zstrm_init:
      beam_deflate_end(&self._zstrm)
      self._zstrm_init = False
    if self._comp_buf != NULL:
      free(self._comp_buf)
      self._comp_buf = NULL
      self._comp_cap = 0

  def __init__(
      self,
      file_handle,
      parsed_schema,
      AvroSchemaSpec spec,
      str codec='null',
      Py_ssize_t sync_interval=262144):
    import fastavro
    if codec not in ('null', 'deflate'):
      raise ValueError(f"Unsupported fast codec: {codec}")
    self._file_handle = file_handle
    self._parsed_schema = parsed_schema
    self._codec = codec
    self._sync_interval = sync_interval
    self._sync_marker = os.urandom(16)
    self._spec = spec
    self._buf = AvroByteBuffer(max(sync_interval + 4096, 65536))
    self._block_count = 0
    self._schemaless_writer = fastavro.schemaless_writer
    if codec == 'deflate' and BEAM_ZLIB_ENABLED:
      if beam_deflate_init(&self._zstrm) == BEAM_Z_OK:
        self._zstrm_init = True
    # Emit the standard OCF header using fastavro's public Writer API.
    fastavro.write.Writer(
        file_handle,
        parsed_schema,
        codec=codec,
        sync_interval=sync_interval,
        sync_marker=self._sync_marker)

  @property
  def schema(self):
    return self._parsed_schema

  def tell(self):
    return self._file_handle.tell() + self._buf.pos

  def write(self, record):
    cdef Py_ssize_t saved_pos = self._buf.pos
    cdef bytes fallback_bytes
    try:
      _enc_val(self._buf, self._spec, record)
    except _FastEncodeFallback:
      self._buf.pos = saved_pos
      bio = io.BytesIO()
      self._schemaless_writer(bio, self._parsed_schema, record)
      fallback_bytes = bio.getvalue()
      self._buf.write_raw(
          <const uint8_t*>PyBytes_AS_STRING(fallback_bytes),
          PyBytes_GET_SIZE(fallback_bytes))
    self._block_count += 1
    if self._buf.pos >= self._sync_interval:
      self.flush()

  def flush(self):
    cdef bytes raw, payload
    cdef object comp
    cdef unsigned long src_len, bound, out_len
    cdef Py_ssize_t need, hdr_len
    cdef uint8_t *new_buf
    cdef uint8_t *start
    cdef uint8_t hdr[20]
    cdef int rc, n1, n2
    if self._block_count > 0:
      if self._zstrm_init and self._buf.pos <= 0x7FFFFFFF:
        src_len = <unsigned long>self._buf.pos
        if beam_deflate_reset(&self._zstrm) == BEAM_Z_OK:
          bound = beam_deflate_bound(&self._zstrm, src_len) + 64
          if bound <= 0x7FFFFFFF:
            # Reserve 20-byte prefix headroom for count+size varints and 16-byte
            # suffix for the sync marker so the entire framed block is emitted
            # in a single file_handle.write() without intermediate copies.
            need = <Py_ssize_t>(20 + bound + 16)
            if need > self._comp_cap:
              new_buf = <uint8_t*>realloc(self._comp_buf, need)
              if new_buf == NULL:
                raise MemoryError()
              self._comp_buf = new_buf
              self._comp_cap = need
            out_len = 0
            with nogil:
              rc = beam_deflate_once(
                  &self._zstrm,
                  self._buf.data,
                  src_len,
                  self._comp_buf + 20,
                  bound,
                  &out_len)
            if rc == BEAM_Z_STREAM_END:
              n1 = _write_varint_into(hdr, self._block_count)
              n2 = _write_varint_into(hdr + n1, <int64_t>out_len)
              hdr_len = n1 + n2
              start = self._comp_buf + (20 - hdr_len)
              memcpy(start, hdr, hdr_len)
              memcpy(
                  self._comp_buf + 20 + out_len,
                  PyBytes_AS_STRING(self._sync_marker),
                  16)
              self._file_handle.write(
                  PyBytes_FromStringAndSize(
                      <const char*>start, hdr_len + <Py_ssize_t>out_len + 16))
              self._buf.pos = 0
              self._block_count = 0
              return
      raw = self._buf.get_bytes()
      if self._codec == 'deflate':
        comp = zlib.compressobj(zlib.Z_DEFAULT_COMPRESSION, zlib.DEFLATED, -15)
        payload = comp.compress(raw) + comp.flush()
      else:
        payload = raw
      self._file_handle.write(
          _encode_varint_bytes(self._block_count) +
          _encode_varint_bytes(PyBytes_GET_SIZE(payload)))
      self._file_handle.write(payload)
      self._file_handle.write(self._sync_marker)
      self._buf.pos = 0
      self._block_count = 0
