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

"""Cython wire-format codec for ``google.pubsub.v1.PubsubMessage``."""

import datetime as _py_datetime

from cpython.bytes cimport (
    PyBytes_AS_STRING,
    PyBytes_CheckExact,
    PyBytes_FromStringAndSize,
    PyBytes_GET_SIZE,
)
from cpython.dict cimport PyDict_CheckExact, PyDict_Next, PyDict_SetItem, PyDict_Size
from cpython.ref cimport PyObject
from cpython.unicode cimport PyUnicode_CheckExact, PyUnicode_DecodeUTF8, PyUnicode_GET_LENGTH
from libc.stdint cimport int64_t, uint8_t, uint64_t
from libc.string cimport memcpy

cdef extern from "Python.h":
  const char* PyUnicode_AsUTF8AndSize(object unicode, Py_ssize_t *size) except NULL

cdef object _UTC = _py_datetime.timezone.utc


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


cdef inline int _read_varint(
    const uint8_t *buf, Py_ssize_t n, Py_ssize_t *pos, uint64_t *out) noexcept nogil:
  cdef Py_ssize_t i = pos[0]
  if i >= n:
    return 0
  cdef uint8_t b = buf[i]
  if b < 0x80:
    pos[0] = i + 1
    out[0] = b
    return 1
  cdef uint64_t val = b & 0x7F
  cdef int shift = 7
  i += 1
  while i < n and shift < 64:
    b = buf[i]
    i += 1
    val |= (<uint64_t>(b & 0x7F)) << shift
    if b < 0x80:
      pos[0] = i
      out[0] = val
      return 1
    shift += 7
  return 0


cdef inline Py_ssize_t _varint_size(uint64_t v) noexcept nogil:
  if v < 0x80:
    return 1
  elif v < 0x4000:
    return 2
  elif v < 0x200000:
    return 3
  elif v < 0x10000000:
    return 4
  cdef Py_ssize_t sz = 5
  v >>= 35
  while v > 0:
    sz += 1
    v >>= 7
  return sz


cdef inline Py_ssize_t _write_varint(uint8_t *out, Py_ssize_t pos, uint64_t v) noexcept nogil:
  while v >= 0x80:
    out[pos] = <uint8_t>((v & 0x7F) | 0x80)
    pos += 1
    v >>= 7
  out[pos] = <uint8_t>v
  return pos + 1


def make_publish_time(int64_t secs, int64_t nanos, object dt_ns_cls):
  """Construct ``DatetimeWithNanoseconds`` from validated (seconds, nanos)."""
  cdef int64_t days = secs // 86400
  cdef int64_t rem = secs % 86400
  cdef int cy, cm, cd, hh, mm, ss
  _civil_from_days(days, &cy, &cm, &cd)
  hh = <int>(rem // 3600)
  mm = <int>((rem % 3600) // 60)
  ss = <int>(rem % 60)
  return dt_ns_cls(
      cy, cm, cd, hh, mm, ss, nanosecond=<int>nanos, tzinfo=_UTC)


def encode_bytes_only(bytes data):
  """Fast single-allocation protobuf encoder for data-only PubsubMessage."""
  cdef Py_ssize_t dlen = PyBytes_GET_SIZE(data)
  if dlen == 0:
    return b''
  if dlen > 10000000:
    raise ValueError('A pubsub message data field must not exceed 10MB')
  cdef Py_ssize_t vlen = _varint_size(<uint64_t>dlen)
  cdef Py_ssize_t total = 1 + vlen + dlen
  if total > 10000000:
    raise ValueError(
        'Serialized pubsub message exceeds the publish request limit of 10MB')
  cdef bytes out = PyBytes_FromStringAndSize(NULL, total)
  cdef uint8_t *dst = <uint8_t*>PyBytes_AS_STRING(out)
  dst[0] = 0x0A
  cdef Py_ssize_t pos = _write_varint(dst, 1, <uint64_t>dlen)
  memcpy(dst + pos, PyBytes_AS_STRING(data), dlen)
  return out


def decode_pubsub_message(bytes proto_msg, object msg_cls, object dt_ns_cls):
  """Fast Cython wire-format parser for ``google.pubsub.v1.PubsubMessage``.

  Returns a constructed ``msg_cls`` instance, or ``None`` if the wire payload
  uses an unknown tag, negative timestamp, or fails bounds checks (caller falls
  back to ``google.cloud.pubsub.types.PubsubMessage.deserialize``).
  """
  cdef const uint8_t *buf = <const uint8_t*>PyBytes_AS_STRING(proto_msg)
  cdef Py_ssize_t n = PyBytes_GET_SIZE(proto_msg)
  cdef Py_ssize_t i = 0
  cdef Py_ssize_t end, fend
  cdef uint8_t tag, ft
  cdef uint64_t ln, fln, secs, nanos
  cdef bint has_publish_time = False

  cdef bytes data = b''
  cdef dict attributes = {}
  cdef object message_id = ''
  cdef object ordering_key = ''
  cdef object k, v

  while i < n:
    tag = buf[i]
    i += 1
    if tag == 0x0A:  # field 1: bytes data
      if not _read_varint(buf, n, &i, &ln):
        return None
      end = i + <Py_ssize_t>ln
      if end > n or end < i:
        return None
      data = PyBytes_FromStringAndSize(<const char*>buf + i, <Py_ssize_t>ln)
      i = end
    elif tag == 0x12:  # field 2: map<string, string> attributes
      if not _read_varint(buf, n, &i, &ln):
        return None
      end = i + <Py_ssize_t>ln
      if end > n or end < i:
        return None
      k = ''
      v = ''
      while i < end:
        ft = buf[i]
        i += 1
        if not _read_varint(buf, end, &i, &fln):
          return None
        fend = i + <Py_ssize_t>fln
        if fend > end or fend < i:
          return None
        if ft == 0x0A:
          k = PyUnicode_DecodeUTF8(<const char*>buf + i, <Py_ssize_t>fln, NULL)
        elif ft == 0x12:
          v = PyUnicode_DecodeUTF8(<const char*>buf + i, <Py_ssize_t>fln, NULL)
        else:
          return None
        i = fend
      PyDict_SetItem(attributes, k, v)
    elif tag == 0x1A:  # field 3: string message_id
      if not _read_varint(buf, n, &i, &ln):
        return None
      end = i + <Py_ssize_t>ln
      if end > n or end < i:
        return None
      message_id = PyUnicode_DecodeUTF8(<const char*>buf + i, <Py_ssize_t>ln, NULL)
      i = end
    elif tag == 0x22:  # field 4: google.protobuf.Timestamp publish_time
      if not _read_varint(buf, n, &i, &ln):
        return None
      end = i + <Py_ssize_t>ln
      if end > n or end < i or dt_ns_cls is None:
        return None
      secs = 0
      nanos = 0
      while i < end:
        ft = buf[i]
        i += 1
        if not _read_varint(buf, end, &i, &fln):
          return None
        if ft == 0x08:
          if fln > 253402300799:  # 9999-12-31T23:59:59Z
            return None
          secs = fln
        elif ft == 0x10:
          if fln >= 1000000000:
            return None
          nanos = fln
        else:
          return None
      has_publish_time = True
    elif tag == 0x2A:  # field 5: string ordering_key
      if not _read_varint(buf, n, &i, &ln):
        return None
      end = i + <Py_ssize_t>ln
      if end > n or end < i:
        return None
      ordering_key = PyUnicode_DecodeUTF8(<const char*>buf + i, <Py_ssize_t>ln, NULL)
      i = end
    else:
      return None

  cdef object msg = object.__new__(msg_cls)
  msg.data = data
  msg.attributes = attributes
  msg.message_id = message_id
  msg._publish_time = None
  msg._publish_time_ts = (<int64_t>secs, <int64_t>nanos) if has_publish_time else None
  msg.ordering_key = ordering_key
  return msg


def encode_pubsub_message(
    object data,
    object attributes,
    object message_id,
    object ordering_key):
  """Fast Cython wire-format encoder for ``google.pubsub.v1.PubsubMessage``.

  Validates Pub/Sub message quota limits in the same pass and assumes
  ``publish_time is None``. Returns ``bytes`` or ``None`` if any field is not
  an exact bytes/dict/str (caller falls back to protobuf serializer).
  """
  if not PyBytes_CheckExact(data):
    return None
  if attributes is not None and not PyDict_CheckExact(attributes):
    return None
  if message_id is not None and not PyUnicode_CheckExact(message_id):
    return None
  if ordering_key and not PyUnicode_CheckExact(ordering_key):
    return None

  cdef Py_ssize_t dlen = PyBytes_GET_SIZE(data)
  if dlen > 10000000:
    raise ValueError('A pubsub message data field must not exceed 10MB')
  cdef const char *dptr = PyBytes_AS_STRING(data)
  cdef Py_ssize_t total = 0

  if dlen > 0:
    total += 1 + _varint_size(<uint64_t>dlen) + dlen

  cdef Py_ssize_t ppos = 0
  cdef PyObject *pk = NULL
  cdef PyObject *pv = NULL
  cdef object ko, vo
  cdef const char *kp
  cdef const char *vp
  cdef Py_ssize_t klen = 0
  cdef Py_ssize_t vlen = 0
  cdef Py_ssize_t elen = 0
  cdef Py_ssize_t nattrs = 0

  if attributes is not None:
    nattrs = PyDict_Size(attributes)
    if nattrs > 100:
      raise ValueError(
          'A pubsub message must not have more than 100 attributes.')
    if nattrs > 0:
      while PyDict_Next(attributes, &ppos, &pk, &pv):
        ko = <object>pk
        vo = <object>pv
        if not PyUnicode_CheckExact(ko) or not PyUnicode_CheckExact(vo):
          return None
        if PyUnicode_GET_LENGTH(ko) > 256:
          raise ValueError(
              'A pubsub message attribute key must not exceed 256 bytes.')
        if PyUnicode_GET_LENGTH(vo) > 1024:
          raise ValueError(
              'A pubsub message attribute value must not exceed 1024 bytes')
        kp = PyUnicode_AsUTF8AndSize(ko, &klen)
        vp = PyUnicode_AsUTF8AndSize(vo, &vlen)
        elen = 0
        if klen > 0:
          elen += 1 + _varint_size(<uint64_t>klen) + klen
        if vlen > 0:
          elen += 1 + _varint_size(<uint64_t>vlen) + vlen
        total += 1 + _varint_size(<uint64_t>elen) + elen

  cdef const char *mid_ptr = NULL
  cdef Py_ssize_t mid_len = 0
  if message_id:
    mid_ptr = PyUnicode_AsUTF8AndSize(message_id, &mid_len)
    if mid_len > 0:
      total += 1 + _varint_size(<uint64_t>mid_len) + mid_len

  cdef const char *ok_ptr = NULL
  cdef Py_ssize_t ok_len = 0
  if ordering_key:
    if PyUnicode_GET_LENGTH(ordering_key) > 1024:
      raise ValueError(
          'A pubsub message ordering key must not exceed 1024 bytes.')
    ok_ptr = PyUnicode_AsUTF8AndSize(ordering_key, &ok_len)
    if ok_len > 0:
      total += 1 + _varint_size(<uint64_t>ok_len) + ok_len

  if total > 10000000:
    raise ValueError(
        'Serialized pubsub message exceeds the publish request limit of '
        '10MB')

  if total == 0:
    return b''

  cdef bytes out_bytes = PyBytes_FromStringAndSize(NULL, total)
  cdef uint8_t *out = <uint8_t*>PyBytes_AS_STRING(out_bytes)
  cdef Py_ssize_t pos = 0

  if dlen > 0:
    out[pos] = 0x0A
    pos = _write_varint(out, pos + 1, <uint64_t>dlen)
    memcpy(out + pos, dptr, dlen)
    pos += dlen

  if nattrs > 0:
    ppos = 0
    while PyDict_Next(attributes, &ppos, &pk, &pv):
      ko = <object>pk
      vo = <object>pv
      kp = PyUnicode_AsUTF8AndSize(ko, &klen)
      vp = PyUnicode_AsUTF8AndSize(vo, &vlen)
      elen = 0
      if klen > 0:
        elen += 1 + _varint_size(<uint64_t>klen) + klen
      if vlen > 0:
        elen += 1 + _varint_size(<uint64_t>vlen) + vlen
      out[pos] = 0x12
      pos = _write_varint(out, pos + 1, <uint64_t>elen)
      if klen > 0:
        out[pos] = 0x0A
        pos = _write_varint(out, pos + 1, <uint64_t>klen)
        memcpy(out + pos, kp, klen)
        pos += klen
      if vlen > 0:
        out[pos] = 0x12
        pos = _write_varint(out, pos + 1, <uint64_t>vlen)
        memcpy(out + pos, vp, vlen)
        pos += vlen

  if mid_len > 0:
    out[pos] = 0x1A
    pos = _write_varint(out, pos + 1, <uint64_t>mid_len)
    memcpy(out + pos, mid_ptr, mid_len)
    pos += mid_len

  if ok_len > 0:
    out[pos] = 0x2A
    pos = _write_varint(out, pos + 1, <uint64_t>ok_len)
    memcpy(out + pos, ok_ptr, ok_len)
    pos += ok_len

  return out_bytes
