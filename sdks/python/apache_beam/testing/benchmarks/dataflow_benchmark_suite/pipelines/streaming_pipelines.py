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
"""Python streaming benchmarks: S1-I7, S1-I12, S2-I2, S8-I3, S22-I1, S22-I2."""

import argparse
import json
import logging
from typing import Any
from typing import Dict
from typing import Sequence
from typing import Tuple

import apache_beam as beam
from apache_beam import pvalue
from apache_beam.io import filesystems
from apache_beam.io.gcp import bigquery
from apache_beam.io.gcp import pubsub
from apache_beam.io.kafka import ReadFromKafka
from apache_beam.ml.inference.base import ModelHandler
from apache_beam.ml.inference.base import PredictionResult
from apache_beam.ml.inference.base import RunInference
from apache_beam.options.pipeline_options import PipelineOptions
from . import common
from apache_beam.transforms import managed
from apache_beam.transforms import trigger
from apache_beam.transforms import window
from apache_beam.transforms.periodicsequence import PeriodicImpulse

DLQ_TAG = 'dlq'


def apply_s1_passthrough(pcoll):
  """S1-I7 / S1-I12: Stateless pass-through streaming ingestion."""
  return pcoll | 'S1/StatelessPassThrough' >> beam.Map(common.normalize_dict)


def apply_s2_streaming_gbk(pcoll, window_sec: int = 60):
  """S2-I2: High-cardinality 1m FixedWindow single-hop raw GroupByKey."""
  return (
      pcoll
      | 'S2/FixedWindow' >> beam.WindowInto(window.FixedWindows(window_sec))
      | 'S2/KeyByRecordKey' >> beam.Map(lambda r: (r['record_key'], r))
      | 'S2/GroupByKey' >> beam.GroupByKey()
      | 'S2/EmitGrouped' >> beam.FlatMap(lambda kv: kv[1]))


def apply_s8_side_input_combine(
    pcoll,
    lookup_side_input,
    window_sec: int = 60,
    dlq_rate: float = 0.01,
):
  """S8-I3: Periodic side input enrichment + 1% DLQ + 1m FixedWindow CombinePerKey."""
  class _EnrichAndDlq(beam.DoFn):
    def process(self, r: Dict[str, Any], lookup: Dict[str, str]):
      bucket = common.stable_hash64(r['record_key']) % 10000
      if bucket < int(round(dlq_rate * 10000)):
        yield pvalue.TaggedOutput(DLQ_TAG, r)
        return
      ref = lookup.get(r['record_key'], 'miss') if lookup else 'miss'
      yield {**r, 'payload': ref[:64]}

  split = pcoll | 'S8/EnrichAndSplitDlq' >> beam.ParDo(
      _EnrichAndDlq(), lookup_side_input).with_outputs(DLQ_TAG, main='main')

  combined = (
      split.main
      | 'S8/FixedWindow' >> beam.WindowInto(window.FixedWindows(window_sec))
      | 'S8/KeyByRecordKey' >> beam.Map(lambda r: (r['record_key'], r))
      | 'S8/CombinePerKey' >> beam.CombinePerKey(common.MetricStatsCombineFn())
      | 'S8/FormatRow' >> beam.Map(lambda kv: common.normalize_dict({
          'record_key': kv[0],
          'event_ts_ms': kv[1]['max_ts_ms'],
          'customer_id': kv[1]['count'],
          'item_id': kv[1]['sample_item_id'],
          'metric_value': kv[1]['sum'],
          'payload': 's8_py_xlang',
      })))
  return combined, split[DLQ_TAG]


class DistilBertStreamingHandler(ModelHandler[Tuple[str, str], PredictionResult, Any]):
  """S22-I1: DistilBERT-base-uncased TensorRT/PyTorch FP16 streaming sentiment handler."""
  def __init__(self, model_uri: str = '', batch_size: int = 64, use_mock: bool = False):
    self._model_uri = model_uri
    self._batch_size = batch_size
    self._use_mock = use_mock

  def batch_elements_kwargs(self) -> Dict[str, Any]:
    return {'min_batch_size': 1, 'max_batch_size': self._batch_size}

  def share_model_across_processes(self) -> bool:
    return not self._use_mock

  def load_model(self):
    if self._use_mock:
      return 'mock_distilbert_fp16'
    import torch
    from transformers import AutoModelForSequenceClassification
    from transformers import AutoTokenizer
    device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
    model_id = 'distilbert-base-uncased-finetuned-sst-2-english'
    tokenizer = AutoTokenizer.from_pretrained(model_id)
    model = AutoModelForSequenceClassification.from_pretrained(model_id)
    if self._model_uri:
      with filesystems.FileSystems.open(self._model_uri) as fh:
        model.load_state_dict(torch.load(fh, map_location=device), strict=False)
    model.eval().to(device)
    if device.type == 'cuda':
      model = model.half()
    return (tokenizer, model, device)

  def run_inference(self, batch: Sequence[Tuple[str, str]], model: Any, inference_args=None):
    if self._use_mock:
      return [
          PredictionResult(example=k, inference={'label': int(len(txt) & 1), 'score': 0.94})
          for k, txt in batch
      ]
    import torch
    tokenizer, net, device = model
    keys = [k for k, _ in batch]
    texts = [txt for _, txt in batch]
    enc = tokenizer(texts, padding=True, truncation=True, max_length=128, return_tensors='pt').to(device)
    with torch.no_grad():
      probs = torch.softmax(net(**enc).logits.float(), dim=1)
      scores, labels = torch.max(probs, dim=1)
    return [
        PredictionResult(example=keys[i], inference={'label': int(labels[i]), 'score': float(scores[i])})
        for i in range(len(keys))
    ]


class EfficientNetRightfitHandler(ModelHandler[Tuple[str, bytes], PredictionResult, Any]):
  """S22-I2: EfficientNet-B0 PyTorch CPU rightfitted streaming image classifier."""
  def __init__(self, model_uri: str = '', batch_size: int = 16, use_mock: bool = False):
    self._model_uri = model_uri
    self._batch_size = batch_size
    self._use_mock = use_mock

  def batch_elements_kwargs(self) -> Dict[str, Any]:
    return {'min_batch_size': 1, 'max_batch_size': self._batch_size}

  def share_model_across_processes(self) -> bool:
    return not self._use_mock

  def load_model(self):
    if self._use_mock:
      return 'mock_efficientnet_b0'
    import torch
    import torchvision.models as models
    model = models.efficientnet_b0(weights=None)
    if self._model_uri:
      with filesystems.FileSystems.open(self._model_uri) as fh:
        model.load_state_dict(torch.load(fh, map_location='cpu'), strict=False)
    model.eval()
    return model

  def run_inference(self, batch: Sequence[Tuple[str, bytes]], model: Any, inference_args=None):
    if self._use_mock:
      return [
          PredictionResult(example=uri, inference={'class_id': common.stable_hash64(uri) % 1000, 'score': 0.88})
          for uri, _ in batch
      ]
    import io
    from PIL import Image
    import torch
    from torchvision import transforms
    preprocess = transforms.Compose([
        transforms.Resize(256),
        transforms.CenterCrop(224),
        transforms.ToTensor(),
    ])
    uris, tensors = [], []
    for uri, raw in batch:
      img = Image.open(io.BytesIO(raw)).convert('RGB')
      tensors.append(preprocess(img))
      uris.append(uri)
    with torch.no_grad():
      logits = model(torch.stack(tensors))
      scores, labels = torch.max(torch.softmax(logits, dim=1), dim=1)
    return [
        PredictionResult(example=uris[i], inference={'class_id': int(labels[i]), 'score': float(scores[i])})
        for i in range(len(uris))
    ]


def apply_s22_distilbert_streaming(raw_pcoll, model_uri: str = '', batch_size: int = 64, use_mock: bool = False):
  """S22-I1: Sentences 50k streaming DistilBERT TensorRT GPU inference + Pub/Sub DLQ."""
  class _ParseText(beam.DoFn):
    def process(self, raw_bytes: bytes):
      text = raw_bytes.decode('utf-8', errors='replace').strip()
      rec = common.parse_json_or_csv(text)
      if rec['category'] < 0 or not rec['payload']:
        yield pvalue.TaggedOutput(DLQ_TAG, rec)
      else:
        yield (rec['record_key'], rec['payload'])

  parsed = raw_pcoll | 'S22/ParseSentence' >> beam.ParDo(_ParseText()).with_outputs(
      DLQ_TAG, main='main')
  preds = (
      parsed.main
      | 'S22/DistilBertRunInference' >> RunInference(
          DistilBertStreamingHandler(model_uri=model_uri, batch_size=batch_size, use_mock=use_mock))
      | 'S22/FormatSentiment' >> beam.Map(lambda pr: common.normalize_dict({
          'record_key': str(pr.example),
          'metric_value': float(pr.inference['score']),
          'category': int(pr.inference['label']),
          'payload': json.dumps(pr.inference),
      })))
  return preds, parsed[DLQ_TAG]


def apply_s22_efficientnet_rightfit(
    raw_pcoll,
    *,
    model_uri: str = '',
    batch_size: int = 16,
    window_sec: int = 60,
    trigger_sec: int = 30,
    use_mock: bool = False,
):
  """S22-I2: ImageNet URI out-of-band GCS fetch (IO pool) + EfficientNet-B0 CPU (ML pool rightfit)."""
  class _FetchImageUri(beam.DoFn):
    def process(self, raw_bytes: bytes):
      rec = common.parse_json_or_csv(raw_bytes.decode('utf-8', errors='replace'))
      uri = rec['payload']
      if rec['category'] < 0 or not uri or uri.startswith('corrupt://'):
        yield pvalue.TaggedOutput(DLQ_TAG, rec)
        return
      if use_mock:
        yield (uri, b'fake_jpeg_bytes')
        return
      try:
        with filesystems.FileSystems.open(uri) as fh:
          yield (uri, fh.read())
      except Exception as exc:
        yield pvalue.TaggedOutput(DLQ_TAG, {**rec, 'category': -1, 'payload': str(exc)})

  # IO pool rightfitting hint: 4 vCPU / 15 GB
  fetched = (
      raw_pcoll
      | 'S22/FetchImagePoolIO' >> beam.ParDo(_FetchImageUri())
          .with_outputs(DLQ_TAG, main='main')
          .with_resource_hints(min_ram='15GB', cpu_count='4'))

  # 60s FixedWindow with 30s early processing-time trigger + ML pool rightfitting hint: 8 vCPU / 30 GB
  preds = (
      fetched.main
      | 'S22/Window60sTrigger30s' >> beam.WindowInto(
          window.FixedWindows(window_sec),
          trigger=trigger.AfterWatermark(
              early=trigger.AfterProcessingTime(trigger_sec)),
          accumulation_mode=trigger.AccumulationMode.DISCARDING)
      | 'S22/EfficientNetPoolML' >> RunInference(
          EfficientNetRightfitHandler(model_uri=model_uri, batch_size=batch_size, use_mock=use_mock)
      ).with_resource_hints(min_ram='30GB', cpu_count='8')
      | 'S22/FormatImagePred' >> beam.Map(lambda pr: common.normalize_dict({
          'record_key': str(pr.example),
          'metric_value': float(pr.inference['score']),
          'category': int(pr.inference['class_id']),
          'payload': json.dumps(pr.inference),
      })))
  return preds, fetched[DLQ_TAG]


def _build_periodic_lookup_side_input(p, bq_lookup_table: str, refresh_sec: int):
  class _LoadLookup(beam.DoFn):
    def process(self, tick):
      lookup: Dict[str, str] = {}
      if bq_lookup_table:
        from google.cloud import bigquery as gcp_bq
        client = gcp_bq.Client()
        sql_table = bq_lookup_table.replace(':', '.')
        for row in client.query(
            f'SELECT record_key, payload FROM `{sql_table}` LIMIT 100000').result():
          lookup[str(row[0])] = str(row[1])
      else:
        for i in range(2048):
          lookup[f'k_{i}'] = f'ref_{tick}_{i}'
      yield lookup

  return pvalue.AsSingleton(
      p
      | 'SideInput/PeriodicImpulse' >> PeriodicImpulse(fire_interval=max(15, refresh_sec))
      | 'SideInput/GlobalWindow' >> beam.WindowInto(
          window.GlobalWindows(),
          trigger=trigger.Repeatedly(trigger.AfterProcessingTime(1)),
          accumulation_mode=trigger.AccumulationMode.DISCARDING)
      | 'SideInput/LoadBQTable' >> beam.ParDo(_LoadLookup())
      | 'SideInput/KeepLatest' >> beam.combiners.Latest.Globally().without_defaults(),
      default_value={})


def main(argv=None):
  parser = argparse.ArgumentParser()
  parser.add_argument('--benchmark_id', required=True)
  parser.add_argument('--topology', required=True)
  parser.add_argument('--pubsub_input_subscription', default='')
  parser.add_argument('--pubsub_output_topic', default='')
  parser.add_argument('--pubsub_dlq_topic', default='')
  parser.add_argument('--kafka_bootstrap_servers', default='localhost:9092')
  parser.add_argument('--kafka_input_topic', default='bench-input')
  parser.add_argument('--kafka_consumer_group', default='')
  parser.add_argument('--bq_output_table', default='')
  parser.add_argument('--bq_lookup_table', default='')
  parser.add_argument('--iceberg_warehouse', default='')
  parser.add_argument('--iceberg_output_table', default='bench_out.streaming_results')
  parser.add_argument('--iceberg_trigger_sec', type=int, default=60)
  parser.add_argument('--window_sec', type=int, default=60)
  parser.add_argument('--side_input_refresh_sec', type=int, default=180)
  parser.add_argument('--dlq_rate', type=float, default=0.01)
  parser.add_argument('--model_uri', default='')
  parser.add_argument('--batch_size', type=int, default=64)
  parser.add_argument('--use_mock_model', action='store_true')
  parser.add_argument('--async_submit', action='store_true')
  known_args, pipeline_args = parser.parse_known_args(argv)

  options = PipelineOptions(pipeline_args, streaming=True, save_main_session=True)
  with common.enter_xlang_context(options):
    p = beam.Pipeline(options=options)
    bid = known_args.benchmark_id.upper()

    def _kafka_consumer_cfg(bootstrap: str) -> Dict[str, str]:
      cfg = {'bootstrap.servers': bootstrap}
      if known_args.kafka_consumer_group:
        cfg['group.id'] = known_args.kafka_consumer_group
      if '.managedkafka.' in bootstrap:
        cfg.update({
            'security.protocol': 'SASL_SSL',
            'sasl.mechanism': 'OAUTHBEARER',
            'sasl.login.callback.handler.class':
                'com.google.cloud.hosted.kafka.auth.GcpLoginCallbackHandler',
            'sasl.jaas.config':
                'org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;',
        })
      return cfg

    if bid == 'S1-I7':
      inp = (
          p
          | 'S1/ReadPubsub' >> pubsub.ReadFromPubSub(subscription=known_args.pubsub_input_subscription)
          | 'S1/Parse' >> beam.Map(lambda b: common.parse_json_or_csv(b.decode('utf-8', errors='replace'))))
      out = apply_s1_passthrough(inp)
      _ = (
          out
          | 'S1/ToBytes' >> beam.Map(lambda r: json.dumps(r).encode('utf-8'))
          | 'S1/WritePubsub' >> pubsub.WriteToPubSub(topic=known_args.pubsub_output_topic))
    elif bid == 'S1-I12':
      inp = (
          p
          | 'S1/ReadKafkaXlang' >> ReadFromKafka(
              consumer_config=_kafka_consumer_cfg(known_args.kafka_bootstrap_servers),
              topics=[known_args.kafka_input_topic])
          | 'S1/Parse' >> beam.Map(lambda kv: common.parse_json_or_csv(kv[1].decode('utf-8', errors='replace'))))
      rows = apply_s1_passthrough(inp) | 'S1/ToBeamRow' >> beam.Map(common.dict_to_row).with_output_types(common.BenchmarkRow)
      iceberg_cfg = {
          'table': known_args.iceberg_output_table,
          'catalog_name': 'benchmark_catalog',
          'catalog_properties': {
              'type': 'hadoop',
              'warehouse': known_args.iceberg_warehouse,
              'io-impl': 'org.apache.iceberg.gcp.gcs.GCSFileIO',
          },
          'config_properties': {
              'fs.gs.auth.type': 'APPLICATION_DEFAULT',
          },
          'triggering_frequency_seconds': known_args.iceberg_trigger_sec,
      }
      _ = rows | 'S1/WriteManagedIceberg' >> managed.Write(managed.ICEBERG, config=iceberg_cfg)
    elif bid == 'S2-I2':
      inp = (
          p
          | 'S2/ReadPubsub' >> pubsub.ReadFromPubSub(subscription=known_args.pubsub_input_subscription)
          | 'S2/Parse' >> beam.Map(lambda b: common.parse_json_or_csv(b.decode('utf-8', errors='replace'))))
      out = apply_s2_streaming_gbk(inp, window_sec=known_args.window_sec)
      _ = (
          out
          | 'S2/ToBytes' >> beam.Map(lambda r: json.dumps(r).encode('utf-8'))
          | 'S2/WritePubsub' >> pubsub.WriteToPubSub(topic=known_args.pubsub_output_topic))
    elif bid == 'S8-I3':
      inp = (
          p
          | 'S8/ReadKafkaXlang' >> ReadFromKafka(
              consumer_config=_kafka_consumer_cfg(known_args.kafka_bootstrap_servers),
              topics=[known_args.kafka_input_topic])
          | 'S8/Parse' >> beam.Map(lambda kv: common.parse_json_or_csv(kv[1].decode('utf-8', errors='replace'))))
      lookup = _build_periodic_lookup_side_input(
          p, known_args.bq_lookup_table, known_args.side_input_refresh_sec)
      main_out, dlq_out = apply_s8_side_input_combine(
          inp, lookup, window_sec=known_args.window_sec, dlq_rate=known_args.dlq_rate)
      common.write_bq_dicts(
          main_out,
          known_args.bq_output_table,
          method=bigquery.WriteToBigQuery.Method.STORAGE_WRITE_API,
          at_least_once=True,
          write_disposition=bigquery.BigQueryDisposition.WRITE_APPEND,
          name='S8/BqAlo')
      if known_args.pubsub_dlq_topic:
        _ = (
            dlq_out
            | 'S8/DlqBytes' >> beam.Map(lambda r: json.dumps(r).encode('utf-8'))
            | 'S8/WriteDlq' >> pubsub.WriteToPubSub(topic=known_args.pubsub_dlq_topic))
    elif bid == 'S22-I1':
      raw = p | 'S22/ReadPubsub' >> pubsub.ReadFromPubSub(subscription=known_args.pubsub_input_subscription)
      preds, dlq = apply_s22_distilbert_streaming(
          raw,
          model_uri=known_args.model_uri,
          batch_size=known_args.batch_size,
          use_mock=known_args.use_mock_model)
      _ = (
          preds
          | 'S22/ToBytes' >> beam.Map(lambda r: json.dumps(r).encode('utf-8'))
          | 'S22/WritePubsub' >> pubsub.WriteToPubSub(topic=known_args.pubsub_output_topic))
      if known_args.pubsub_dlq_topic:
        _ = (
            dlq
            | 'S22/DlqBytes' >> beam.Map(lambda r: json.dumps(r).encode('utf-8'))
            | 'S22/WriteDlq' >> pubsub.WriteToPubSub(topic=known_args.pubsub_dlq_topic))
    elif bid == 'S22-I2':
      raw = p | 'S22/ReadPubsub' >> pubsub.ReadFromPubSub(subscription=known_args.pubsub_input_subscription)
      preds, dlq = apply_s22_efficientnet_rightfit(
          raw,
          model_uri=known_args.model_uri,
          batch_size=known_args.batch_size,
          use_mock=known_args.use_mock_model)
      common.write_bq_dicts(
          preds,
          known_args.bq_output_table,
          method=bigquery.WriteToBigQuery.Method.STORAGE_WRITE_API,
          at_least_once=False,
          triggering_frequency=5,
          num_streams=128,
          write_disposition=bigquery.BigQueryDisposition.WRITE_APPEND,
          name='S22/BqSwaEo')
      if known_args.pubsub_dlq_topic:
        _ = (
            dlq
            | 'S22/DlqBytes' >> beam.Map(lambda r: json.dumps(r).encode('utf-8'))
            | 'S22/WriteDlq' >> pubsub.WriteToPubSub(topic=known_args.pubsub_dlq_topic))
    else:
      raise ValueError(f'Unsupported Python streaming benchmark_id: {bid}')

    result = p.run()
  if hasattr(result, 'job_id'):
    print(f'SUBMITTED_JOB_ID={result.job_id()}')
  if not known_args.async_submit:
    result.wait_until_finish()


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  main()
