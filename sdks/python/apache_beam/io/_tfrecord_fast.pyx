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

"""Cython slicing-by-8 CRC32C and buffered TFRecord framing fast paths."""

from cpython.buffer cimport Py_buffer, PyBUF_SIMPLE, PyObject_GetBuffer, PyBuffer_Release
from cpython.bytes cimport PyBytes_AS_STRING, PyBytes_CheckExact, PyBytes_FromStringAndSize, PyBytes_GET_SIZE
from libc.stdint cimport uint8_t, uint32_t, uint64_t
from libc.stdlib cimport free, malloc, realloc
from libc.string cimport memcpy

cdef uint32_t _CRC32C_T[8][256]


cdef void _init_crc32c_tables() noexcept nogil:
  cdef uint32_t poly = 0x82F63B78u
  cdef uint32_t i, j, c
  for i in range(256):
    c = i
    for j in range(8):
      if c & 1u:
        c = (c >> 1) ^ poly
      else:
        c >>= 1
    _CRC32C_T[0][i] = c
  for i in range(256):
    c = _CRC32C_T[0][i]
    for j in range(1, 8):
      c = _CRC32C_T[0][c & 0xFFu] ^ (c >> 8)
      _CRC32C_T[j][i] = c


_init_crc32c_tables()


cdef inline uint32_t _crc32c_bytes(const uint8_t *data, Py_ssize_t length) noexcept nogil:
  """Slicing-by-8 Castagnoli CRC32C over raw bytes."""
  cdef uint32_t crc = 0xFFFFFFFFu
  cdef Py_ssize_t i = 0
  cdef uint32_t lo, hi
  while i + 8 <= length:
    lo = (
        (<uint32_t>data[i])
        | ((<uint32_t>data[i + 1]) << 8)
        | ((<uint32_t>data[i + 2]) << 16)
        | ((<uint32_t>data[i + 3]) << 24)) ^ crc
    hi = (
        (<uint32_t>data[i + 4])
        | ((<uint32_t>data[i + 5]) << 8)
        | ((<uint32_t>data[i + 6]) << 16)
        | ((<uint32_t>data[i + 7]) << 24))
    crc = (
        _CRC32C_T[7][lo & 0xFFu]
        ^ _CRC32C_T[6][(lo >> 8) & 0xFFu]
        ^ _CRC32C_T[5][(lo >> 16) & 0xFFu]
        ^ _CRC32C_T[4][(lo >> 24) & 0xFFu]
        ^ _CRC32C_T[3][hi & 0xFFu]
        ^ _CRC32C_T[2][(hi >> 8) & 0xFFu]
        ^ _CRC32C_T[1][(hi >> 16) & 0xFFu]
        ^ _CRC32C_T[0][(hi >> 24) & 0xFFu])
    i += 8
  while i < length:
    crc = _CRC32C_T[0][(crc ^ data[i]) & 0xFFu] ^ (crc >> 8)
    i += 1
  return crc ^ 0xFFFFFFFFu


cdef inline uint32_t _mask_crc32c(uint32_t crc) noexcept nogil:
  return (((crc >> 15) | (crc << 17)) + 0xA282EAD8u) & 0xFFFFFFFFu


cdef inline void _write_u32_le(uint8_t *dst, uint32_t v) noexcept nogil:
  dst[0] = <uint8_t>(v & 0xFFu)
  dst[1] = <uint8_t>((v >> 8) & 0xFFu)
  dst[2] = <uint8_t>((v >> 16) & 0xFFu)
  dst[3] = <uint8_t>((v >> 24) & 0xFFu)


cdef inline void _write_u64_le(uint8_t *dst, uint64_t v) noexcept nogil:
  dst[0] = <uint8_t>(v & 0xFFu)
  dst[1] = <uint8_t>((v >> 8) & 0xFFu)
  dst[2] = <uint8_t>((v >> 16) & 0xFFu)
  dst[3] = <uint8_t>((v >> 24) & 0xFFu)
  dst[4] = <uint8_t>((v >> 32) & 0xFFu)
  dst[5] = <uint8_t>((v >> 40) & 0xFFu)
  dst[6] = <uint8_t>((v >> 48) & 0xFFu)
  dst[7] = <uint8_t>((v >> 56) & 0xFFu)


def crc32c_fast(object value):
  """Compute Castagnoli CRC32C of any buffer-protocol object in C."""
  cdef const uint8_t *ptr
  cdef Py_ssize_t n
  cdef Py_buffer view
  if PyBytes_CheckExact(value):
    ptr = <const uint8_t*>PyBytes_AS_STRING(value)
    n = PyBytes_GET_SIZE(value)
    return _crc32c_bytes(ptr, n)
  PyObject_GetBuffer(value, &view, PyBUF_SIMPLE)
  try:
    return _crc32c_bytes(<const uint8_t*>view.buf, view.len)
  finally:
    PyBuffer_Release(&view)


cdef class FastBufferedTFRecordWriter:
  """Cython buffered TFRecord writer with zero per-record Python allocations."""
  cdef object _file_handle
  cdef object _write_fn
  cdef uint8_t *_buf
  cdef Py_ssize_t _cap
  cdef Py_ssize_t _pos
  cdef Py_ssize_t _flush_threshold

  def __cinit__(self, object file_handle, Py_ssize_t flush_threshold=262144):
    self._file_handle = file_handle
    self._write_fn = file_handle.write
    self._flush_threshold = flush_threshold if flush_threshold > 0 else 262144
    self._cap = self._flush_threshold + 65536
    self._buf = <uint8_t*>malloc(self._cap)
    if self._buf == NULL:
      raise MemoryError()
    self._pos = 0

  def __dealloc__(self):
    if self._buf != NULL:
      free(self._buf)
      self._buf = NULL

  cdef inline int _ensure(self, Py_ssize_t need) except -1:
    cdef Py_ssize_t req = self._pos + need
    cdef Py_ssize_t new_cap
    cdef uint8_t *nb
    if req <= self._cap:
      return 0
    new_cap = self._cap
    while new_cap < req:
      new_cap *= 2
    nb = <uint8_t*>realloc(self._buf, new_cap)
    if nb == NULL:
      raise MemoryError()
    self._buf = nb
    self._cap = new_cap
    return 0

  cdef inline int _flush_buf(self) except -1:
    cdef bytes chunk
    if self._pos > 0:
      chunk = PyBytes_FromStringAndSize(<const char*>self._buf, self._pos)
      self._pos = 0
      self._write_fn(chunk)
    return 0

  cpdef write_tfrecord(self, object value):
    cdef const uint8_t *src
    cdef Py_ssize_t n
    cdef Py_buffer view
    cdef bint release_view = False
    cdef uint8_t *dst
    cdef uint32_t len_mask, data_mask

    if PyBytes_CheckExact(value):
      src = <const uint8_t*>PyBytes_AS_STRING(value)
      n = PyBytes_GET_SIZE(value)
    else:
      PyObject_GetBuffer(value, &view, PyBUF_SIMPLE)
      release_view = True
      src = <const uint8_t*>view.buf
      n = view.len

    try:
      self._ensure(n + 16)
      dst = self._buf + self._pos
      _write_u64_le(dst, <uint64_t>n)
      len_mask = _mask_crc32c(_crc32c_bytes(dst, 8))
      _write_u32_le(dst + 8, len_mask)
      if n > 0:
        memcpy(dst + 12, src, n)
      data_mask = _mask_crc32c(_crc32c_bytes(src, n))
      _write_u32_le(dst + 12 + n, data_mask)
      self._pos += n + 16
    finally:
      if release_view:
        PyBuffer_Release(&view)

    if self._pos >= self._flush_threshold:
      self._flush_buf()

  def flush(self):
    self._flush_buf()
    self._file_handle.flush()

  def close(self):
    self._flush_buf()
    self._file_handle.close()

  def __getattr__(self, name):
    return getattr(self._file_handle, name)
