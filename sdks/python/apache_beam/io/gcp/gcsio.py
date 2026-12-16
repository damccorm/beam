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

"""Google Cloud Storage client.

This library evolved from the Google App Engine GCS client available at
https://github.com/GoogleCloudPlatform/appengine-gcs-client.

**Updates to the I/O connector code**

For any significant updates to this I/O connector, please consider involving
corresponding code reviewers mentioned in
https://github.com/apache/beam/blob/master/sdks/python/OWNERS
"""

# pytype: skip-file

import collections
import concurrent.futures
import inspect
import io
import logging
import os
import re
import threading
import time
from typing import Optional
from typing import Union

from apache_beam import version as beam_version
from apache_beam.internal.gcp import auth
from apache_beam.metrics.metric import Metrics
from apache_beam.options.pipeline_options import GoogleCloudOptions
from apache_beam.options.pipeline_options import PipelineOptions

try:
  # pylint: disable=wrong-import-order, wrong-import-position
  # pylint: disable=ungrouped-imports
  from google.api_core.exceptions import Conflict
  from google.api_core.exceptions import RequestRangeNotSatisfiable
  from google.api_core.exceptions import RetryError
  from google.cloud import storage
  from google.cloud.exceptions import NotFound
  from google.cloud.exceptions import from_http_response
  from google.cloud.storage.fileio import BlobReader
  from google.cloud.storage.fileio import BlobWriter
  try:
    from google.cloud.storage.fileio import SlidingBuffer
  except ImportError:
    SlidingBuffer = None  # type: ignore
  from google.cloud.storage.retry import DEFAULT_RETRY

  from apache_beam.io.gcp import gcsio_retry
  GCS_INSTALLED = True
  _SUPPORTS_SINGLE_SHOT_DOWNLOAD = (
      'single_shot_download' in inspect.signature(
          storage.Blob.download_to_file).parameters)
except ImportError:
  GCS_INSTALLED = False
  _SUPPORTS_SINGLE_SHOT_DOWNLOAD = False
  RequestRangeNotSatisfiable = Exception  # type: ignore
  storage = None  # type: ignore
  BlobReader = object  # type: ignore
  BlobWriter = object  # type: ignore
  SlidingBuffer = None  # type: ignore
  DEFAULT_RETRY = None  # type: ignore

__all__ = ['GcsIO', 'create_storage_client']

_LOGGER = logging.getLogger(__name__)

DEFAULT_READ_BUFFER_SIZE = 16 * 1024 * 1024
DEFAULT_WRITE_BUFFER_SIZE = 16 * 1024 * 1024

_DEFAULT_UNIVERSE_DOMAIN = 'googleapis.com'

# Writes are performed as resumable uploads, which require the chunk size to be
# a multiple of 256 KiB.
WRITE_BUFFER_SIZE_MULTIPLE = 256 * 1024

# Maximum number of operations permitted in GcsIO.copy_batch() and
# GcsIO.delete_batch().
MAX_BATCH_OPERATION_SIZE = 100


def parse_gcs_path(gcs_path, object_optional=False):
  """Return the bucket and object names of the given gs:// path."""
  match = re.match('^gs://([^/]+)/(.*)$', gcs_path)
  if match is None or (match.group(2) == '' and not object_optional):
    raise ValueError(
        'GCS path must be in the form gs://<bucket>/<object>. '
        f'Encountered {gcs_path!r}')
  return match.group(1), match.group(2)


def default_gcs_bucket_name(project, region):
  from hashlib import md5
  return 'dataflow-staging-%s-%s' % (
      region, md5(project.encode('utf8')).hexdigest())


def _get_project_number(project_id, credentials=None):
  """Resolves a project ID to its project number using Cloud Resource Manager API."""
  from google.cloud import resourcemanager_v3
  client = resourcemanager_v3.ProjectsClient(credentials=credentials)
  project_info = client.get_project(name=f"projects/{project_id}")
  # project_info.name is of the form "projects/PROJECT_NUMBER"
  return int(project_info.name.split('/')[-1])


def _validate_bucket_project(bucket, project_id, credentials=None):
  """Verifies that the GCS bucket is owned by the executing project."""
  bucket_project_number = bucket.project_number

  if bucket_project_number is None:
    raise ValueError(
        f'Bucket gs://{bucket.name} does not have a project number. '
        'Unable to verify bucket ownership, which is required to prevent '
        'staging the pipeline to a potentially malicious bucket in another '
        'project.')

  try:
    project_number = _get_project_number(project_id, credentials=credentials)
  except Exception as e:
    raise ValueError(
        f'Failed to resolve project number for project {project_id}: {e}. '
        'Unable to verify bucket ownership, which is required to prevent '
        'staging the pipeline to a potentially malicious bucket in another '
        'project.') from e

  if bucket_project_number != project_number:
    raise ValueError(
        f'Bucket gs://{bucket.name} is not owned by project {project_id}.')


def get_or_create_default_gcs_bucket(options):
  """Create a default GCS bucket for this project."""
  if getattr(options, 'dataflow_kms_key', None):
    _LOGGER.warning(
        'Cannot create a default bucket when --dataflow_kms_key is set.')
    return None

  project = getattr(options, 'project', None)
  region = getattr(options, 'region', None)
  if not project or not region:
    return None

  bucket_name = default_gcs_bucket_name(project, region)
  gcs = GcsIO(pipeline_options=options)
  bucket = gcs.get_bucket(bucket_name)
  if bucket:
    _validate_bucket_project(
        bucket, project, credentials=getattr(gcs.client, '_credentials', None))
    return bucket
  else:
    _LOGGER.warning(
        'Creating default GCS bucket for project %s: gs://%s',
        project,
        bucket_name)
    try:
      return gcs.create_bucket(bucket_name, project, location=region)
    except Conflict:
      bucket = gcs.get_bucket(bucket_name)
      if bucket:
        _validate_bucket_project(
            bucket,
            project,
            credentials=getattr(gcs.client, '_credentials', None))
        return bucket
      raise


def create_storage_client(pipeline_options, use_credentials=True):
  """Create a GCS client for Beam via GCS Client Library.

  Args:
    pipeline_options(apache_beam.options.pipeline_options.PipelineOptions):
      the options of the pipeline.
    use_credentials(bool): whether to create an authenticated client based
      on pipeline options or an anonymous client.

  Returns:
    A google.cloud.storage.client.Client instance.
  """
  if use_credentials:
    credentials = auth.get_service_credentials(pipeline_options)
  else:
    credentials = None

  if credentials:
    google_cloud_options = pipeline_options.view_as(GoogleCloudOptions)
    from google.api_core import client_info
    beam_client_info = client_info.ClientInfo(
        user_agent="apache-beam/%s (GPN:Beam)" % beam_version.__version__)

    extra_headers = {
        "x-goog-custom-audit-job": google_cloud_options.job_name
        if google_cloud_options.job_name else "UNKNOWN"
    }

    # Note: Custom audit entries with "job" key will overwrite the default above
    if google_cloud_options.gcs_custom_audit_entries is not None:
      extra_headers.update(google_cloud_options.gcs_custom_audit_entries)

    google_auth_credentials = credentials.get_google_auth_credentials()

    # storage.Client only reads the universe domain from client_options; it
    # ignores GOOGLE_CLOUD_UNIVERSE_DOMAIN and the credentials' universe
    # domain, and fails if the latter differs from its default
    # (googleapis.com). Set it explicitly to support non-default universes
    # such as Trusted Partner Cloud (TPC).
    universe_domain = (
        os.environ.get('GOOGLE_CLOUD_UNIVERSE_DOMAIN') or
        getattr(google_auth_credentials, 'universe_domain', None))
    client_options = None
    if (isinstance(universe_domain, str) and
        universe_domain != _DEFAULT_UNIVERSE_DOMAIN):
      client_options = {'universe_domain': universe_domain}

    client = storage.Client(
        credentials=google_auth_credentials,
        project=google_cloud_options.project,
        client_info=beam_client_info,
        client_options=client_options,
        extra_headers=extra_headers)
    # Expand urllib3 connection pool for multi-threaded Dataflow workers
    try:
      from requests.adapters import HTTPAdapter
      adapter = HTTPAdapter(pool_connections=64, pool_maxsize=64)
      client._http.mount('https://', adapter)
      client._http.mount('http://', adapter)
    except Exception:
      pass
    return client
  else:
    return storage.Client.create_anonymous_client()


class GcsIO(object):
  """Google Cloud Storage I/O client."""
  def __init__(
      self,
      storage_client: Optional['storage.Client'] = None,
      pipeline_options: Optional[Union[dict, PipelineOptions]] = None) -> None:
    if pipeline_options is None:
      pipeline_options = PipelineOptions()
    elif isinstance(pipeline_options, dict):
      pipeline_options = PipelineOptions.from_dictionary(pipeline_options)
    if storage_client is None:
      if not GCS_INSTALLED:
        message = (
            'GCP dependencies are not installed, and no alternative '
            'client was provided to GcsIO.')
        raise RuntimeError(message)
      storage_client = create_storage_client(pipeline_options)

    google_cloud_options = pipeline_options.view_as(GoogleCloudOptions)
    self.enable_read_bucket_metric = getattr(
        google_cloud_options, 'enable_bucket_read_metric_counter', False)
    self.enable_write_bucket_metric = getattr(
        google_cloud_options, 'enable_bucket_write_metric_counter', False)

    self.client = storage_client
    self._rewrite_cb = None
    self.bucket_to_project_number = {}
    self._storage_client_retry = (
        gcsio_retry.get_retry(pipeline_options) if GCS_INSTALLED else None)
    self._use_blob_generation = getattr(
        google_cloud_options, 'enable_gcsio_blob_generation', False)
    self._read_buffer_size = getattr(
        google_cloud_options, 'gcs_read_buffer_size_bytes', None)
    if self._read_buffer_size is None:
      self._read_buffer_size = DEFAULT_READ_BUFFER_SIZE
    self._write_buffer_size = getattr(
        google_cloud_options, 'gcs_write_buffer_size_bytes', None)
    if self._write_buffer_size is None:
      self._write_buffer_size = DEFAULT_WRITE_BUFFER_SIZE

  def get_project_number(self, bucket):
    if bucket not in self.bucket_to_project_number:
      bucket_metadata = self.get_bucket(bucket_name=bucket)
      if bucket_metadata:
        self.bucket_to_project_number[bucket] = bucket_metadata.projectNumber

    return self.bucket_to_project_number.get(bucket, None)

  def get_bucket(self, bucket_name, **kwargs):
    """Returns an object bucket from its name, or None if it does not exist."""
    try:
      return self.client.lookup_bucket(
          bucket_name, retry=self._storage_client_retry, **kwargs)
    except NotFound:
      return None

  def create_bucket(
      self,
      bucket_name,
      project,
      kms_key=None,
      location=None,
      soft_delete_retention_duration_seconds=0):
    """Create and return a GCS bucket in a specific project."""

    try:
      bucket = self.client.bucket(bucket_name)
      bucket.soft_delete_policy.retention_duration_seconds = (
          soft_delete_retention_duration_seconds)
      bucket = self.client.create_bucket(
          bucket_or_name=bucket,
          project=project,
          location=location,
          retry=self._storage_client_retry)
      if kms_key:
        bucket.default_kms_key_name(kms_key)
        bucket.patch()
      return bucket
    except NotFound:
      return None

  def open(
      self,
      filename,
      mode='r',
      read_buffer_size=None,
      mime_type='application/octet-stream',
      write_buffer_size=None):
    """Open a GCS file path for reading or writing.

    Args:
      filename (str): GCS file path in the form ``gs://<bucket>/<object>``.
      mode (str): ``'r'`` for reading or ``'w'`` for writing.
      read_buffer_size (int): Buffer size to use during read operations.
        Defaults to the value of the ``--gcs_read_buffer_size_bytes``
        pipeline option, or ``DEFAULT_READ_BUFFER_SIZE`` when that option is
        not set.
      mime_type (str): Mime type to set for write operations.
      write_buffer_size (int): Buffer size to use during write operations.
        Must be a multiple of 256 KiB. Defaults to the value of the
        ``--gcs_write_buffer_size_bytes`` pipeline option, or
        ``DEFAULT_WRITE_BUFFER_SIZE`` when that option is not set.

    Returns:
      GCS file object.

    Raises:
      ValueError: Invalid open file mode.
    """
    if read_buffer_size is None:
      read_buffer_size = self._read_buffer_size
    if write_buffer_size is None:
      write_buffer_size = self._write_buffer_size

    bucket_name, blob_name = parse_gcs_path(filename)
    bucket = self.client.bucket(bucket_name)

    if mode == 'r' or mode == 'rb':
      blob = bucket.blob(blob_name)
      return BeamBlobReader(
          blob,
          chunk_size=read_buffer_size,
          enable_read_bucket_metric=self.enable_read_bucket_metric,
          retry=self._storage_client_retry)
    elif mode == 'w' or mode == 'wb':
      blob = bucket.blob(blob_name)
      return BeamBlobWriter(
          blob,
          mime_type,
          chunk_size=write_buffer_size,
          enable_write_bucket_metric=self.enable_write_bucket_metric,
          retry=self._storage_client_retry)
    else:
      raise ValueError('Invalid file open mode: %s.' % mode)

  def delete(self, path, recursive=False):
    """Deletes the object at the given GCS path.

    If the path is a directory (prefix), it deletes all blobs under that prefix
    when recursive=True.

    Args:
      path: GCS file path pattern in the form gs://<bucket>/<name>.
      recursive (bool, optional): If True, deletes all objects under the prefix
          when the path is a directory (default: False).
    """
    bucket_name, blob_name = parse_gcs_path(path)
    bucket = self.client.bucket(bucket_name)
    if recursive:
      # List all blobs under the prefix.
      blobs_to_delete = bucket.list_blobs(
          prefix=blob_name, retry=self._storage_client_retry)
      # Collect full paths for batch deletion.
      paths_to_delete = [
          f'gs://{bucket_name}/{blob.name}' for blob in blobs_to_delete
      ]
      if paths_to_delete:
        # Delete them in batches.
        results = self.delete_batch(paths_to_delete)
        # Log any errors encountered during batch deletion.
        errors = [f'{path}: {err}' for path, err in results if err is not None]
        if errors:
          _LOGGER.warning(
              'Failed to delete some objects during recursive delete of %s: %s',
              path,
              ', '.join(errors))
    else:
      # Delete only the specific blob.
      self._delete_blob(bucket, blob_name)

  def _delete_blob(self, bucket, blob_name):
    """Helper method to delete a single blob from GCS.

    Args:
      bucket: The GCS bucket object.
      blob_name: The name of the blob to delete under the bucket.
    """
    if self._use_blob_generation:
      # Fetch blob generation if required.
      blob = bucket.get_blob(blob_name, retry=self._storage_client_retry)
      generation = getattr(blob, "generation", None)
    else:
      generation = None
    try:
      bucket.delete_blob(
          blob_name,
          if_generation_match=generation,
          retry=self._storage_client_retry)
    except NotFound:
      return

  def _batch_with_retry(self, requests, fn):
    current_requests = [*enumerate(requests)]
    responses = [None for _ in current_requests]

    @self._storage_client_retry
    def run_with_retry():
      current_batch = self.client.batch(raise_exception=False)
      with current_batch:
        for _, request in current_requests:
          fn(request)
      last_retryable_exception = None
      for (i, current_pair), response in zip(
        [*current_requests], current_batch._responses
      ):
        responses[i] = response
        should_retry = (
            response.status_code >= 400 and
            self._storage_client_retry._predicate(from_http_response(response)))
        if should_retry:
          last_retryable_exception = from_http_response(response)
        else:
          current_requests.remove((i, current_pair))
      if last_retryable_exception:
        raise last_retryable_exception

    try:
      run_with_retry()
    except RetryError:
      pass

    return responses

  def _delete_batch_request(self, path):
    bucket_name, blob_name = parse_gcs_path(path)
    bucket = self.client.bucket(bucket_name)
    bucket.delete_blob(blob_name)

  def delete_batch(self, paths):
    """Deletes the objects at the given GCS paths.

    Args:
      paths: List of GCS file path patterns or Dict with GCS file path patterns
             as keys. The patterns are in the form gs://<bucket>/<name>, but
             not to exceed MAX_BATCH_OPERATION_SIZE in length.

    Returns: List of tuples of (path, exception) in the same order as the
             paths argument, where exception is None if the operation
             succeeded or the relevant exception if the operation failed.
    """
    final_results = []
    s = 0
    if not isinstance(paths, list): paths = list(iter(paths))
    while s < len(paths):
      if (s + MAX_BATCH_OPERATION_SIZE) < len(paths):
        current_paths = paths[s:s + MAX_BATCH_OPERATION_SIZE]
      else:
        current_paths = paths[s:]
      responses = self._batch_with_retry(
          current_paths, self._delete_batch_request)
      for i, path in enumerate(current_paths):
        error_code = None
        resp = responses[i]
        if resp.status_code >= 400 and resp.status_code != 404:
          error_code = resp.status_code
        final_results.append((path, error_code))

      s += MAX_BATCH_OPERATION_SIZE

    return final_results

  def copy(self, src, dest):
    """Copies the given GCS object from src to dest.

    Args:
      src: GCS file path pattern in the form gs://<bucket>/<name>.
      dest: GCS file path pattern in the form gs://<bucket>/<name>.

    Raises:
      Any exceptions during copying
    """
    src_bucket_name, src_blob_name = parse_gcs_path(src)
    dest_bucket_name, dest_blob_name= parse_gcs_path(dest, object_optional=True)
    src_bucket = self.client.bucket(src_bucket_name)
    if self._use_blob_generation:
      src_blob = src_bucket.get_blob(src_blob_name)
      if src_blob is None:
        raise NotFound("source blob %s not found during copying" % src)
      src_generation = src_blob.generation
    else:
      src_blob = src_bucket.blob(src_blob_name)
      src_generation = None
    dest_bucket = self.client.bucket(dest_bucket_name)
    if not dest_blob_name:
      dest_blob_name = None
    src_bucket.copy_blob(
        src_blob,
        dest_bucket,
        new_name=dest_blob_name,
        source_generation=src_generation,
        retry=self._storage_client_retry)

  def _copy_batch_request(self, pair):
    src_bucket_name, src_blob_name = parse_gcs_path(pair[0])
    dest_bucket_name, dest_blob_name = parse_gcs_path(pair[1])
    src_bucket = self.client.bucket(src_bucket_name)
    src_blob = src_bucket.blob(src_blob_name)
    dest_bucket = self.client.bucket(dest_bucket_name)
    src_bucket.copy_blob(src_blob, dest_bucket, dest_blob_name)

  def copy_batch(self, src_dest_pairs):
    """Copies the given GCS objects from src to dest.

    Args:
      src_dest_pairs: list of (src, dest) tuples of gs://<bucket>/<name> files
                      paths to copy from src to dest, not to exceed
                      MAX_BATCH_OPERATION_SIZE in length.

    Returns: List of tuples of (src, dest, exception) in the same order as the
             src_dest_pairs argument, where exception is None if the operation
             succeeded or the relevant exception if the operation failed.
    """
    final_results = []
    s = 0
    while s < len(src_dest_pairs):
      if (s + MAX_BATCH_OPERATION_SIZE) < len(src_dest_pairs):
        current_pairs = src_dest_pairs[s:s + MAX_BATCH_OPERATION_SIZE]
      else:
        current_pairs = src_dest_pairs[s:]
      responses = self._batch_with_retry(
          current_pairs, self._copy_batch_request)
      for i, pair in enumerate(current_pairs):
        error_code = None
        resp = responses[i]
        if resp.status_code >= 400:
          error_code = resp.status_code
        final_results.append((pair[0], pair[1], error_code))

      s += MAX_BATCH_OPERATION_SIZE

    return final_results

  # We intentionally do not decorate this method with a retry, since the
  # underlying copy and delete operations are already idempotent operations.
  def copytree(self, src, dest):
    """Renames the given GCS "directory" recursively from src to dest.

    Args:
      src: GCS file path pattern in the form gs://<bucket>/<name>/.
      dest: GCS file path pattern in the form gs://<bucket>/<name>/.
    """
    assert src.endswith('/')
    assert dest.endswith('/')
    for entry, _ in self.list_files(src):
      rel_path = entry[len(src):]
      self.copy(entry, dest + rel_path)

  # We intentionally do not decorate this method with a retry, since the
  # underlying copy and delete operations are already idempotent operations.
  def rename(self, src, dest):
    """Renames the given GCS object from src to dest.

    Args:
      src: GCS file path pattern in the form gs://<bucket>/<name>.
      dest: GCS file path pattern in the form gs://<bucket>/<name>.
    """
    self.copy(src, dest)
    self.delete(src)

  def exists(self, path):
    """Returns whether the given GCS object exists.

    Args:
      path: GCS file path pattern in the form gs://<bucket>/<name>.
    """
    bucket_name, blob_name = parse_gcs_path(path)
    bucket = self.client.bucket(bucket_name)
    blob = bucket.blob(blob_name)
    return blob.exists(retry=self._storage_client_retry)

  def checksum(self, path):
    """Looks up the checksum of a GCS object.

    Args:
      path: GCS file path pattern in the form gs://<bucket>/<name>.
    """
    return self._gcs_object(path).crc32c

  def size(self, path):
    """Returns the size of a single GCS object.

    This method does not perform glob expansion. Hence the given path must be
    for a single GCS object.

    Returns: size of the GCS object in bytes.
    """
    return self._gcs_object(path).size

  def kms_key(self, path):
    """Returns the KMS key of a single GCS object.

    This method does not perform glob expansion. Hence the given path must be
    for a single GCS object.

    Returns: KMS key name of the GCS object as a string, or None if it doesn't
      have one.
    """
    return self._gcs_object(path).kms_key_name

  def last_updated(self, path):
    """Returns the last updated epoch time of a single GCS object.

    This method does not perform glob expansion. Hence the given path must be
    for a single GCS object.

    Returns: last updated time of the GCS object in second.
    """
    return self._updated_to_seconds(self._gcs_object(path).updated)

  def _status(self, path):
    """For internal use only; no backwards-compatibility guarantees.

    Returns supported fields (checksum, kms_key, last_updated, size) of a
    single object as a dict at once.

    This method does not perform glob expansion. Hence the given path must be
    for a single GCS object.

    Returns: dict of fields of the GCS object.
    """
    gcs_object = self._gcs_object(path)
    file_status = {}
    if hasattr(gcs_object, 'crc32c'):
      file_status['checksum'] = gcs_object.crc32c
    if hasattr(gcs_object, 'kms_key_name'):
      file_status['kms_key'] = gcs_object.kms_key_name
    if hasattr(gcs_object, 'updated'):
      file_status['updated'] = self._updated_to_seconds(gcs_object.updated)
    if hasattr(gcs_object, 'size'):
      file_status['size'] = gcs_object.size
    return file_status

  def _gcs_object(self, path):
    """Returns a gcs object for the given path

    This method does not perform glob expansion. Hence the given path must be
    for a single GCS object. The method will make HTTP requests.

    Returns: GCS object.
    """
    bucket_name, blob_name = parse_gcs_path(path)
    bucket = self.client.bucket(bucket_name)
    blob = bucket.get_blob(blob_name, retry=self._storage_client_retry)
    if blob:
      return blob
    else:
      raise NotFound('Object %s not found', path)

  def list_files(self, path, with_metadata=False):
    """Lists files matching the prefix.

    Args:
      path: GCS file path pattern in the form gs://<bucket>/[name].
      with_metadata: Experimental. Specify whether returns file metadata.

    Returns:
      If ``with_metadata`` is False: generator of tuple(file name, size); if
      ``with_metadata`` is True: generator of
      tuple(file name, tuple(size, timestamp)).
    """
    bucket_name, prefix = parse_gcs_path(path, object_optional=True)
    file_info = set()
    counter = 0
    start_time = time.time()
    if with_metadata:
      _LOGGER.debug("Starting the file information of the input")
    else:
      _LOGGER.debug("Starting the size estimation of the input")
    bucket = self.client.bucket(bucket_name)
    fields = (
        'items(name,bucket,size,updated),nextPageToken'
        if with_metadata else 'items(name,bucket,size),nextPageToken')
    response = self.client.list_blobs(
        bucket, prefix=prefix, fields=fields, retry=self._storage_client_retry)
    for item in response:
      file_name = 'gs://%s/%s' % (item.bucket.name, item.name)
      if file_name not in file_info:
        file_info.add(file_name)
        counter += 1
        if counter % 10000 == 0:
          if with_metadata:
            _LOGGER.info(
                "Finished computing file information of: %s files",
                len(file_info))
          else:
            _LOGGER.info("Finished computing size of: %s files", len(file_info))

        if with_metadata:
          yield file_name, (item.size, self._updated_to_seconds(item.updated))
        else:
          yield file_name, item.size

    _LOGGER.log(
        # do not spam logs when list_files is likely used to check empty folder
        logging.INFO if counter > 0 else logging.DEBUG,
        "Finished listing %s files in %s seconds.",
        counter,
        time.time() - start_time)

  @staticmethod
  def _updated_to_seconds(updated):
    """Helper function transform the updated field of response to seconds"""
    return (
        time.mktime(updated.timetuple()) - time.timezone +
        updated.microsecond / 1000000.0)

  def is_soft_delete_enabled(self, gcs_path):
    try:
      bucket_name, _ = parse_gcs_path(gcs_path, object_optional=True)
      bucket = self.get_bucket(bucket_name)
      if (bucket.soft_delete_policy is not None and
          bucket.soft_delete_policy.retention_duration_seconds > 0):
        return True
    except Exception:
      _LOGGER.warning(
          "Unexpected error occurred when checking soft delete policy for %s" %
          gcs_path)
    return False


_READAHEAD_EXECUTOR_LOCK = threading.Lock()
_READAHEAD_EXECUTOR: Optional[concurrent.futures.ThreadPoolExecutor] = None
_READAHEAD_EXECUTOR_PID: Optional[int] = None
_MAX_PREFETCH_CHUNK_BYTES = 32 * 1024 * 1024
# Stripe large cold reads (>= 16 MiB) across up to 4 parallel bounded HTTP
# Range GETs (pinned to the blob's generation) to cut single-stream GCS latency.
_PARALLEL_READ_MIN_BYTES = 16 * 1024 * 1024
_PARALLEL_READ_SLICE_BYTES = 6 * 1024 * 1024
_PARALLEL_READ_MAX_SLICES = 4
_PARALLEL_READ_MAX_EXTRA_PERMITS = 6
_PARALLEL_READ_SEMAPHORE: Optional[threading.BoundedSemaphore] = None
_PARALLEL_READ_SEMAPHORE_PID: Optional[int] = None
_WRITER_OP_CHUNK = 0
_WRITER_OP_CLOSE = 1
_WRITER_OP_TERMINATE = 2


def _get_parallel_read_semaphore() -> threading.BoundedSemaphore:
  """Returns a process-local semaphore capping extra parallel GCS read slices."""
  global _PARALLEL_READ_SEMAPHORE, _PARALLEL_READ_SEMAPHORE_PID
  pid = os.getpid()
  sem = _PARALLEL_READ_SEMAPHORE
  if sem is not None and _PARALLEL_READ_SEMAPHORE_PID == pid:
    return sem
  with _READAHEAD_EXECUTOR_LOCK:
    if _PARALLEL_READ_SEMAPHORE is None or _PARALLEL_READ_SEMAPHORE_PID != pid:
      _PARALLEL_READ_SEMAPHORE = threading.BoundedSemaphore(
          _PARALLEL_READ_MAX_EXTRA_PERMITS)
      _PARALLEL_READ_SEMAPHORE_PID = pid
    return _PARALLEL_READ_SEMAPHORE


def _get_readahead_executor() -> concurrent.futures.ThreadPoolExecutor:
  """Returns a process-local daemon thread pool for GCS read-ahead."""
  global _READAHEAD_EXECUTOR, _READAHEAD_EXECUTOR_PID
  pid = os.getpid()
  executor = _READAHEAD_EXECUTOR
  if executor is not None and _READAHEAD_EXECUTOR_PID == pid:
    return executor
  with _READAHEAD_EXECUTOR_LOCK:
    if _READAHEAD_EXECUTOR is None or _READAHEAD_EXECUTOR_PID != pid:
      _READAHEAD_EXECUTOR = concurrent.futures.ThreadPoolExecutor(
          max_workers=8, thread_name_prefix='beam-gcs-readahead')
      _READAHEAD_EXECUTOR_PID = pid
    return _READAHEAD_EXECUTOR


class _SingleShotBytesSink:
  """Write-only sink capturing a single-shot GCS download without BytesIO copy."""
  __slots__ = ('_first', '_rest')

  def __init__(self):
    self._first = None
    self._rest = None

  def write(self, data):
    if not data:
      return 0
    if not isinstance(data, bytes):
      data = bytes(data)
    if self._first is None:
      self._first = data
    else:
      if self._rest is None:
        self._rest = [self._first]
      self._rest.append(data)
    return len(data)

  def seek(self, pos, whence=0):
    # Called by google-cloud-storage on decompressive-transcoding reset.
    if pos == 0 and whence == 0:
      self._first = None
      self._rest = None
      return 0
    raise OSError('Only seek(0) is supported')

  def getvalue(self):
    if self._rest is not None:
      return b''.join(self._rest)
    return self._first if self._first is not None else b''


class BeamBlobReader(BlobReader):
  """A reader for GCS blobs with zero-copy chunk buffering and async read-ahead.

  Note that constructing this reader does not issue any request to GCS. Object
  metadata is fetched lazily by the underlying ``BlobReader``, on the first
  read or seek.

  Known limitation: doubly compressed objects, i.e. those stored with both
  "content-encoding=gzip" and "content-type=application/gzip" (or
  "application/x-gzip"), are not supported. Detecting this up front would
  require an extra metadata request on every open, which is too costly to do
  unconditionally. See
  https://github.com/googleapis/google-cloud-python/issues/18423.
  """
  def __init__(
      self,
      blob,
      chunk_size=DEFAULT_READ_BUFFER_SIZE,
      enable_read_bucket_metric=False,
      retry=DEFAULT_RETRY,
      raw_download=True):
    # By default, we always request to retrieve raw data from GCS even if the
    # object meets the criteria of decompressive transcoding
    # (https://cloud.google.com/storage/docs/transcoding).
    super().__init__(
        blob, chunk_size=chunk_size, retry=retry, raw_download=raw_download)

    self.enable_read_bucket_metric = enable_read_bucket_metric
    self.mode = "r"
    self._chunk_data = b''
    self._chunk_start = 0
    self._chunk_end = 0
    self._cursor = 0
    self._eof_reached = False
    self._prefetch_future = None
    self._prefetch_start = -1
    self._prefetch_end = -1
    self._reader_closed = False
    # Avoid google-cloud-storage's 8 KiB streaming loop (_SINGLE_GET_CHUNK_SIZE)
    # and BytesIO double-copy when downloading bounded chunks into bytes.
    self._use_single_shot = (
        _SUPPORTS_SINGLE_SHOT_DOWNLOAD and
        isinstance(blob, storage.Blob) and blob.chunk_size is None and
        'single_shot_download' not in self._download_kwargs)

  @property
  def closed(self):
    return self._reader_closed or super().closed

  def _download_range(self, start, end, blob=None):
    target = self._blob if blob is None else blob
    try:
      if self._use_single_shot:
        sink = _SingleShotBytesSink()
        target.download_to_file(
            sink,
            start=start,
            end=end,
            checksum=None,
            retry=self._retry,
            single_shot_download=True,
            **self._download_kwargs)
        return sink.getvalue()
      return target.download_as_bytes(
          start=start,
          end=end,
          checksum=None,
          retry=self._retry,
          **self._download_kwargs)
    except RequestRangeNotSatisfiable:
      return b''

  def _download_range_maybe_parallel(self, start, end):
    if end is None:
      return self._download_range(start, end)
    total = end - start + 1
    blob_size = self._known_blob_size()
    gen = getattr(self._blob, 'generation', None)
    if (total < _PARALLEL_READ_MIN_BYTES or
        blob_size is None or end >= blob_size or
        not isinstance(self._blob, storage.Blob) or
        not isinstance(gen, int) or
        not self._download_kwargs.get('raw_download', True) or
        getattr(self._blob, '_encryption_key', None) is not None or
        self._blob.chunk_size is not None):
      return self._download_range(start, end)

    desired_slices = min(
        _PARALLEL_READ_MAX_SLICES, total // _PARALLEL_READ_SLICE_BYTES)
    if desired_slices <= 1:
      return self._download_range(start, end)

    sem = _get_parallel_read_semaphore()
    extra_permits = 0
    for _ in range(desired_slices - 1):
      if sem.acquire(blocking=False):
        extra_permits += 1
      else:
        break
    if extra_permits == 0:
      return self._download_range(start, end)

    slices = extra_permits + 1
    base_len = total // slices
    results: list[Optional[bytes]] = [None] * slices
    futures: list[tuple[int, int, concurrent.futures.Future]] = []
    first_error: Optional[BaseException] = None
    executor = _get_readahead_executor()

    def _fetch_slice(s_start, s_end):
      try:
        # Fresh generation-pinned Blob avoids concurrent mutation of
        # self._blob._properties inside _extract_headers_from_download.
        slice_blob = storage.Blob(
            self._blob.name, self._blob.bucket, generation=gen)
        return self._download_range(s_start, s_end, blob=slice_blob)
      finally:
        sem.release()

    try:
      for i in range(1, slices):
        s_off = i * base_len
        s_len = (total - s_off) if i == slices - 1 else base_len
        s_start = start + s_off
        s_end = s_start + s_len - 1
        try:
          fut = executor.submit(_fetch_slice, s_start, s_end)
        except BaseException:
          for _ in range(slices - i):
            sem.release()
          raise
        futures.append((i, s_len, fut))
      # Fetch slice 0 on the calling thread.
      s0 = self._download_range(start, start + base_len - 1)
      if len(s0) != base_len:
        raise OSError(
            f'Unexpected EOF during parallel GCS range read at '
            f'[{start}, {start + base_len}); got {len(s0)} bytes')
      results[0] = s0
    except BaseException as exc:
      first_error = exc
    finally:
      for i, expected_len, fut in futures:
        try:
          chunk = fut.result()
          if len(chunk) != expected_len and first_error is None:
            first_error = OSError(
                f'Unexpected EOF during parallel GCS range read slice {i}; '
                f'expected {expected_len}, got {len(chunk)}')
          results[i] = chunk
        except BaseException as exc:
          if first_error is None:
            first_error = exc
    if first_error is not None:
      raise first_error
    return b''.join(results)  # type: ignore[arg-type]

  def _discard_prefetch(self):
    fut = self._prefetch_future
    if fut is not None:
      fut.cancel()
      self._prefetch_future = None
      self._prefetch_start = -1
      self._prefetch_end = -1

  def _known_blob_size(self):
    sz = self._blob.size
    return sz if (sz is not None and sz > 0) else None

  def _maybe_schedule_prefetch(self, next_start, hint_size):
    if (self._reader_closed or self._eof_reached or
        self._prefetch_future is not None or
        self._chunk_size < WRITE_BUFFER_SIZE_MULTIPLE):
      return
    blob_size = self._known_blob_size()
    if blob_size is not None and next_start >= blob_size:
      self._eof_reached = True
      return
    pf_len = min(max(self._chunk_size, hint_size), _MAX_PREFETCH_CHUNK_BYTES)
    pf_end = next_start + pf_len - 1
    if blob_size is not None and pf_end >= blob_size:
      pf_end = blob_size - 1
    try:
      self._prefetch_future = _get_readahead_executor().submit(
          self._download_range, next_start, pf_end)
      self._prefetch_start = next_start
      self._prefetch_end = pf_end + 1
    except RuntimeError:
      # Interpreter shutdown: fall back to synchronous downloads.
      self._prefetch_future = None

  def tell(self):
    self._checkClosed()
    return self._cursor

  def seek(self, pos, whence=0):
    self._checkClosed()
    if whence == 1 and pos == 0:
      return self._cursor
    if whence not in (0, 1, 2):
      raise ValueError("invalid whence value")

    if self._blob.size is None:
      reload_kwargs = {
          k: v
          for k, v in self._download_kwargs.items()
          if k not in ("raw_download", "single_shot_download")
      }
      self._blob.reload(**reload_kwargs)

    if whence == 0:
      target_pos = pos
    elif whence == 1:
      target_pos = self._cursor + pos
    else:
      target_pos = self._blob.size + pos

    if target_pos < 0:
      raise ValueError(f"negative seek position {target_pos}")
    if target_pos > self._blob.size:
      target_pos = self._blob.size

    self._cursor = target_pos
    self._eof_reached = target_pos >= self._blob.size
    # Keep cached chunk if target falls inside it; discard mismatched prefetch.
    if (self._prefetch_future is not None and
        not (self._prefetch_start <= target_pos < self._prefetch_end) and
        not (self._chunk_start <= target_pos <= self._chunk_end)):
      self._discard_prefetch()
    return target_pos

  def read(self, size=-1):
    self._checkClosed()
    if size == 0:
      return b''

    if size is not None and size > 0:
      # Hot path: serve directly from cached chunk without BytesIO copying.
      if (self._chunk_start <= self._cursor and
          self._cursor + size <= self._chunk_end):
        off = self._cursor - self._chunk_start
        out = self._chunk_data[off:off + size]
        self._cursor += size
        if (self._prefetch_future is None and not self._eof_reached and
            (self._cursor - self._chunk_start) >= (len(self._chunk_data) >> 1)):
          self._maybe_schedule_prefetch(self._chunk_end, size)
        if self.enable_read_bucket_metric:
          Metrics.counter(
              self.__class__,
              "GCS_read_bytes_counter_" + self._blob.bucket.name).inc(len(out))
        return out

      parts = []
      remaining = size
      if self._chunk_start <= self._cursor < self._chunk_end:
        off = self._cursor - self._chunk_start
        chunk_slice = self._chunk_data[off:]
        parts.append(chunk_slice)
        take = len(chunk_slice)
        self._cursor += take
        remaining -= take

      while remaining > 0:
        if (self._prefetch_future is not None and
            self._prefetch_start <= self._cursor < self._prefetch_end):
          fut = self._prefetch_future
          pf_start = self._prefetch_start
          pf_expected = self._prefetch_end - pf_start
          self._prefetch_future = None
          self._prefetch_start = -1
          self._prefetch_end = -1
          data = fut.result()
          self._chunk_data = data
          self._chunk_start = pf_start
          self._chunk_end = pf_start + len(data)
          blob_size = self._known_blob_size()
          if (not data or len(data) < pf_expected or
              (blob_size is not None and self._chunk_end >= blob_size)):
            self._eof_reached = True
          if self._cursor >= self._chunk_end:
            break
        else:
          self._discard_prefetch()
          fetch_start = self._cursor
          blob_size = self._known_blob_size()
          if blob_size is not None and fetch_start >= blob_size:
            self._eof_reached = True
            break
          fetch_len = max(remaining, self._chunk_size)
          fetch_end = fetch_start + fetch_len - 1
          if blob_size is not None and fetch_end >= blob_size:
            fetch_end = blob_size - 1
          data = self._download_range_maybe_parallel(fetch_start, fetch_end)
          self._chunk_data = data
          self._chunk_start = fetch_start
          self._chunk_end = fetch_start + len(data)
          if (not data or
              (blob_size is not None and self._chunk_end >= blob_size) or
              (blob_size is None and len(data) < fetch_len)):
            self._eof_reached = True
          if not data:
            break

        off = self._cursor - self._chunk_start
        avail = self._chunk_end - self._cursor
        if remaining >= avail:
          parts.append(
              self._chunk_data if off == 0 else self._chunk_data[off:])
          self._cursor = self._chunk_end
          remaining -= avail
        else:
          parts.append(self._chunk_data[off:off + remaining])
          self._cursor += remaining
          remaining = 0

      if not self._eof_reached and self._prefetch_future is None:
        self._maybe_schedule_prefetch(self._chunk_end, size)

      out = parts[0] if len(parts) == 1 else b''.join(parts)
    else:
      # Read to EOF.
      parts = []
      if self._chunk_start <= self._cursor < self._chunk_end:
        off = self._cursor - self._chunk_start
        parts.append(self._chunk_data if off == 0 else self._chunk_data[off:])
        self._cursor = self._chunk_end
      if (self._prefetch_future is not None and
          self._prefetch_start <= self._cursor < self._prefetch_end):
        fut = self._prefetch_future
        pf_start = self._prefetch_start
        pf_expected = self._prefetch_end - pf_start
        self._prefetch_future = None
        self._prefetch_start = -1
        self._prefetch_end = -1
        data = fut.result()
        self._chunk_data = data
        self._chunk_start = pf_start
        self._chunk_end = pf_start + len(data)
        if self._cursor < self._chunk_end:
          off = self._cursor - self._chunk_start
          parts.append(data if off == 0 else data[off:])
          self._cursor = self._chunk_end
        blob_size = self._known_blob_size()
        if (not data or len(data) < pf_expected or
            (blob_size is not None and self._chunk_end >= blob_size)):
          self._eof_reached = True
      else:
        self._discard_prefetch()

      if not self._eof_reached:
        blob_size = self._known_blob_size()
        if blob_size is None or self._cursor < blob_size:
          if blob_size is not None:
            rest = self._download_range_maybe_parallel(
                self._cursor, blob_size - 1)
          else:
            rest = self._download_range(self._cursor, None)
          if rest:
            self._chunk_data = rest
            self._chunk_start = self._cursor
            self._chunk_end = self._cursor + len(rest)
            self._cursor = self._chunk_end
            parts.append(rest)
        self._eof_reached = True

      out = parts[0] if len(parts) == 1 else b''.join(parts)

    if self.enable_read_bucket_metric:
      Metrics.counter(
          self.__class__,
          "GCS_read_bytes_counter_" + self._blob.bucket.name).inc(len(out))
    return out

  def readinto(self, b):
    mv = memoryview(b).cast('B')
    data = self.read(len(mv))
    n = len(data)
    mv[:n] = data
    return n

  def close(self):
    if not self._reader_closed:
      self._reader_closed = True
      self._discard_prefetch()
      self._chunk_data = b''
      self._chunk_start = 0
      self._chunk_end = 0
      super().close()


def _crc32c_accepts_bytearray():
  """Returns True if google_crc32c accepts mutable bytearray (google-crc32c >= 1.6).

  Older google-crc32c C extensions parse with ``PyArg_ParseTuple("Iy#")`` which
  rejects ``bytearray`` and ``memoryview`` (even ``toreadonly()``).
  """
  try:
    import google_crc32c
    google_crc32c.Checksum().update(bytearray(b'x'))
    return True
  except Exception:  # pylint: disable=broad-except
    return False


_CRC32C_ACCEPTS_BYTEARRAY = _crc32c_accepts_bytearray()


class _ZeroCopySlidingBuffer:
  """Drop-in replacement for ``google.cloud.storage.fileio.SlidingBuffer``.

  When ``BeamBlobWriter`` passes one exact-sized ``bytes``/``bytearray`` chunk
  at a time, this retains the reference directly and returns it from ``read()``
  without copying through an intermediate ``io.BytesIO`` (eliminating two full
  chunk copies per upload). Falls back to ``io.BytesIO`` if multiple writes
  accumulate before ``flush()``.
  """
  def __init__(self):
    self._direct = None
    self._direct_pos = 0
    self._fallback = None
    self._cursor = 0
    self._closed = False

  def _checkClosed(self):
    if self._closed:
      raise ValueError("I/O operation on closed file.")

  @property
  def closed(self):
    return self._closed

  def _materialize_fallback(self):
    fb = io.BytesIO()
    if self._direct is not None:
      fb.write(self._direct)
      fb.seek(self._direct_pos)
      self._direct = None
      self._direct_pos = 0
    self._fallback = fb
    return fb

  def write(self, b):
    self._checkClosed()
    if (self._direct is None and self._fallback is None and
        isinstance(b, (bytes, bytearray))):
      self._direct = b
      self._direct_pos = 0
      return len(b)
    fb = self._fallback
    if fb is None:
      fb = self._materialize_fallback()
    bookmark = fb.tell()
    fb.seek(0, io.SEEK_END)
    n = fb.write(b)
    fb.seek(bookmark)
    return n

  def read(self, size=-1):
    self._checkClosed()
    d = self._direct
    if d is not None:
      p = self._direct_pos
      rem = len(d) - p
      if p == 0 and (size is None or size < 0 or size >= rem):
        self._direct_pos = rem
        self._cursor += rem
        if type(d) is not bytes and not _CRC32C_ACCEPTS_BYTEARRAY:
          d = bytes(d)
          self._direct = d
        return d
      take = rem if (size is None or size < 0 or size >= rem) else size
      if take <= 0:
        return b''
      data = bytes(memoryview(d)[p:p + take])
      self._direct_pos = p + take
      self._cursor += take
      return data
    if self._fallback is None:
      return b''
    data = self._fallback.read(size)
    self._cursor += len(data)
    return data

  def flush(self):
    self._checkClosed()
    d = self._direct
    if d is not None:
      if self._direct_pos >= len(d):
        self._direct = None
        self._direct_pos = 0
      elif self._direct_pos > 0:
        self._direct = bytes(memoryview(d)[self._direct_pos:])
        self._direct_pos = 0
      return
    fb = self._fallback
    if fb is not None:
      leftover = fb.read()
      if leftover:
        fb.seek(0)
        fb.truncate(0)
        fb.write(leftover)
        fb.seek(0)
      else:
        self._fallback = None

  def tell(self):
    return self._cursor

  def seek(self, pos):
    self._checkClosed()
    diff = pos - self._cursor
    if self._direct is not None:
      new_pos = self._direct_pos + diff
      if diff > 0 or new_pos < 0:
        raise ValueError("Cannot seek() to that value.")
      self._direct_pos = new_pos
      self._cursor = pos
      return pos
    if self._fallback is None:
      if diff != 0:
        raise ValueError("Cannot seek() to that value.")
      return pos
    fb = self._fallback
    initial = fb.tell()
    res = fb.seek(diff, io.SEEK_CUR)
    if res - initial != diff or pos > self._cursor:
      fb.seek(initial)
      raise ValueError("Cannot seek() to that value.")
    self._cursor = pos
    return pos

  def __len__(self):
    if self._direct is not None:
      return len(self._direct)
    if self._fallback is None:
      return 0
    fb = self._fallback
    bookmark = fb.tell()
    length = fb.seek(0, io.SEEK_END)
    fb.seek(bookmark)
    return length

  def close(self):
    self._closed = True
    self._direct = None
    self._direct_pos = 0
    if self._fallback is not None:
      self._fallback.close()
      self._fallback = None


class BeamBlobWriter(BlobWriter):
  """A writer for GCS blobs with fast bytearray staging and async chunk upload."""
  def __init__(
      self,
      blob,
      content_type,
      chunk_size=DEFAULT_WRITE_BUFFER_SIZE,
      ignore_flush=True,
      enable_write_bucket_metric=False,
      retry=DEFAULT_RETRY):
    super().__init__(
        blob,
        content_type=content_type,
        chunk_size=chunk_size,
        ignore_flush=ignore_flush,
        retry=retry)
    self.mode = "w"
    self.enable_write_bucket_metric = enable_write_bucket_metric
    self._staging = None
    self._staging_pos = 0
    self._free_bufs = []
    self._bytes_written = 0
    self._closing = False
    self._writer_closed = False
    self._async_enabled = self._chunk_size >= WRITE_BUFFER_SIZE_MULTIPLE
    if (self._async_enabled and SlidingBuffer is not None and
        isinstance(getattr(self, '_buffer', None), SlidingBuffer)):
      self._buffer = _ZeroCopySlidingBuffer()
    self._bg_cond = threading.Condition()
    # Depth-4 FIFO queue absorbs bursty row-group flushes (e.g. Parquet) without stalling the
    # writer thread on every chunk upload, matching Java GcsUtilV2's bounded async queue.
    self._bg_queue = collections.deque()
    self._bg_max_queued = 4
    self._bg_thread = None
    self._bg_error = None

  @property
  def closed(self):
    return self._writer_closed or super().closed

  def tell(self):
    self._checkClosed()
    return self._bytes_written

  def _ensure_bg_thread(self):
    if self._bg_thread is None:
      t = threading.Thread(
          target=self._upload_worker, name='beam-gcs-upload', daemon=True)
      self._bg_thread = t
      t.start()

  def _enqueue_chunk(self, chunk):
    self._ensure_bg_thread()
    with self._bg_cond:
      while len(self._bg_queue) >= self._bg_max_queued and self._bg_error is None:
        self._bg_cond.wait()
      if self._bg_error is not None:
        raise self._bg_error
      self._bg_queue.append((_WRITER_OP_CHUNK, chunk))
      self._bg_cond.notify_all()

  def _upload_worker(self):
    try:
      while True:
        with self._bg_cond:
          while not self._bg_queue:
            self._bg_cond.wait()
          op, data = self._bg_queue.popleft()
          self._bg_cond.notify_all()
        if op == _WRITER_OP_CHUNK:
          super(BeamBlobWriter, self).write(data)
          if (type(data) is bytearray and len(data) == self._chunk_size and
              not (isinstance(self._buffer, _ZeroCopySlidingBuffer) and
                   self._buffer._direct is data)):
            with self._bg_cond:
              if len(self._free_bufs) <= self._bg_max_queued:
                self._free_bufs.append(data)
        elif op == _WRITER_OP_CLOSE:
          if data:
            super(BeamBlobWriter, self).write(data)
          super(BeamBlobWriter, self).close()
          return
        else:
          super(BeamBlobWriter, self).terminate()
          return
    except BaseException as exc:  # pylint: disable=broad-except
      with self._bg_cond:
        self._bg_error = exc
        self._bg_queue.clear()
        self._bg_cond.notify_all()

  def _acquire_staging(self):
    if self._free_bufs:
      with self._bg_cond:
        if self._free_bufs:
          return self._free_bufs.pop()
    return bytearray(self._chunk_size)

  def _take_staging_tail(self):
    p = self._staging_pos
    if p == 0 or self._staging is None:
      self._staging = None
      self._staging_pos = 0
      return b''
    tail = bytes(memoryview(self._staging)[:p])
    self._staging = None
    self._staging_pos = 0
    return tail

  def write(self, b):
    self._checkClosed()
    if self._closing:
      raise ValueError("I/O operation on closed file.")
    if self._bg_error is not None:
      raise self._bg_error
    mv = memoryview(b)
    n = mv.nbytes
    if n == 0:
      return 0
    if not self._async_enabled:
      bytes_written = super().write(b)
      self._bytes_written += bytes_written
      if self.enable_write_bucket_metric:
        Metrics.counter(
            self.__class__,
            "GCS_write_bytes_counter_" + self._blob.bucket.name).inc(
                bytes_written)
      return bytes_written

    self._bytes_written += n
    if self.enable_write_bucket_metric:
      Metrics.counter(
          self.__class__,
          "GCS_write_bytes_counter_" + self._blob.bucket.name).inc(n)

    cs = self._chunk_size
    bmv = mv.cast('B') if (mv.format != 'B' or mv.ndim != 1) else mv
    pos = 0
    sp = self._staging_pos
    if sp > 0:
      need = cs - sp
      if n < need:
        self._staging[sp:sp + n] = bmv
        self._staging_pos = sp + n
        return n
      self._staging[sp:cs] = bmv[:need]
      pos = need
      chunk = self._staging
      self._staging = None
      self._staging_pos = 0
      self._enqueue_chunk(chunk)

    # Bypass _staging for full chunks directly from caller buffer (0 copies for
    # exact-size immutable bytes, 1 copy into a recycled bytearray otherwise).
    is_bytes = isinstance(b, bytes)
    while n - pos >= cs:
      if is_bytes and pos == 0 and n == cs:
        chunk = b
      elif _CRC32C_ACCEPTS_BYTEARRAY:
        chunk = self._acquire_staging()
        chunk[:] = bmv[pos:pos + cs]
      else:
        chunk = bmv[pos:pos + cs].tobytes()
      pos += cs
      self._enqueue_chunk(chunk)

    if pos < n:
      rem = n - pos
      buf = self._acquire_staging()
      buf[0:rem] = bmv[pos:]
      self._staging = buf
      self._staging_pos = rem
    return n

  def close(self):
    if self._closing or self._writer_closed:
      return
    self._closing = True
    try:
      tail = self._take_staging_tail()
      if self._bg_thread is None:
        if tail:
          super().write(tail)
        super().close()
        return
      with self._bg_cond:
        if self._bg_error is None:
          self._bg_queue.append((_WRITER_OP_CLOSE, tail))
          self._bg_cond.notify_all()
      self._bg_thread.join()
      if self._bg_error is not None:
        raise self._bg_error
    finally:
      self._free_bufs.clear()
      self._writer_closed = True

  def terminate(self):
    if self._closing or self._writer_closed:
      return
    self._closing = True
    self._staging = None
    self._staging_pos = 0
    try:
      if self._bg_thread is None:
        super().terminate()
        return
      with self._bg_cond:
        if self._bg_error is None:
          self._bg_queue.clear()
          self._bg_queue.append((_WRITER_OP_TERMINATE, b''))
          self._bg_cond.notify_all()
          wait_terminate = True
        else:
          wait_terminate = False
      self._bg_thread.join()
      if not wait_terminate:
        super().terminate()
    finally:
      self._free_bufs.clear()
      self._writer_closed = True
