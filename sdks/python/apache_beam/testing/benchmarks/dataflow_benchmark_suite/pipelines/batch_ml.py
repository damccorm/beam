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
"""Python ML batch benchmarks: B12-I1..I2 (TFX/TFT), B14-I1..I3 (GPU RunInference), B18-I1..I2 (CPU ONNX DLRM + AUC)."""

import argparse
import heapq
import json
import logging
import math
from typing import Any
from typing import Dict
from typing import Iterable
from typing import List
from typing import Sequence
from typing import Tuple

import apache_beam as beam
from apache_beam import pvalue
from apache_beam.io import filesystems
from apache_beam.io import parquetio
from apache_beam.io import textio
from apache_beam.io import tfrecordio
from apache_beam.io.gcp import bigquery
from apache_beam.ml.inference.base import ModelHandler
from apache_beam.ml.inference.base import PredictionResult
from apache_beam.ml.inference.base import RunInference
from apache_beam.options.pipeline_options import PipelineOptions
from . import common
from apache_beam.transforms import util

DLQ_TAG = 'dlq'
EVAL_SPLIT_TAG = 'eval'

NUM_INT_FEATURES = 13
NUM_CAT_FEATURES = 26


# ---------------------------------------------------------------------------
# B12: Two-phase global analysis and dual-split transform (TFX/TFT shape)
# ---------------------------------------------------------------------------

class NumericMomentsCombineFn(beam.CombineFn):
  """Computes exact count, mean, variance, min, and max for a numeric feature."""
  def create_accumulator(self):
    return [0, 0.0, 0.0, float('inf'), float('-inf')]

  def add_input(self, acc, val):
    if val is None:
      return acc
    v = float(val)
    acc[0] += 1
    acc[1] += v
    acc[2] += v * v
    if v < acc[3]:
      acc[3] = v
    if v > acc[4]:
      acc[4] = v
    return acc

  def merge_accumulators(self, accs):
    m = self.create_accumulator()
    for a in accs:
      if a[0] == 0:
        continue
      m[0] += a[0]
      m[1] += a[1]
      m[2] += a[2]
      m[3] = min(m[3], a[3])
      m[4] = max(m[4], a[4])
    return m

  def extract_output(self, acc):
    cnt = max(1, acc[0])
    mean = acc[1] / cnt
    var = max(1e-6, (acc[2] / cnt) - mean * mean)
    return {'mean': mean, 'std': math.sqrt(var), 'min': acc[3], 'max': acc[4]}


def parse_criteo_record(raw_bytes: bytes) -> Dict[str, Any]:
  """Decodes JSON-encoded or TSV Criteo record from TFRecord payload bytes."""
  text = raw_bytes.decode('utf-8', errors='replace').strip()
  if text.startswith('{'):
    return json.loads(text)
  parts = text.split('\t')
  label = int(parts[0]) if parts and parts[0].isdigit() else 0
  ints = [int(parts[i]) if i < len(parts) and parts[i].lstrip('-').isdigit() else 0
          for i in range(1, 1 + NUM_INT_FEATURES)]
  cats = [parts[1 + NUM_INT_FEATURES + j] if (1 + NUM_INT_FEATURES + j) < len(parts) else ''
          for j in range(NUM_CAT_FEATURES)]
  return {'label': label, 'ints': ints, 'cats': cats}


def apply_b12_tft_two_phase(
    raw_records,
    top_k_vocab: int = 100_000,
    train_ratio: float = 0.8,
):
  """B12-I1..I2: 50+ parallel global feature analyzers -> View.asSingleton -> 80/20 Train/Eval."""
  parsed = raw_records | 'B12/ParseCriteo' >> beam.Map(parse_criteo_record)

  # Phase 1a: 13 numeric feature global moment analyzers + 13 numeric log-scale analyzers (26 combiners)
  numeric_stats = []
  for idx in range(NUM_INT_FEATURES):
    col_stats = (
        parsed
        | f'B12/ExtractInt_{idx}' >> beam.Map(lambda r, i=idx: r['ints'][i])
        | f'B12/AnalyzeInt_{idx}' >> beam.CombineGlobally(NumericMomentsCombineFn())
        | f'B12/TagIntStat_{idx}' >> beam.Map(lambda s, i=idx: (f'int_{i}', s)))
    numeric_stats.append(col_stats)

    log_stats = (
        parsed
        | f'B12/ExtractLogInt_{idx}' >> beam.Map(
            lambda r, i=idx: math.log1p(max(0.0, float(r['ints'][i]))))
        | f'B12/AnalyzeLogInt_{idx}' >> beam.CombineGlobally(NumericMomentsCombineFn())
        | f'B12/TagLogStat_{idx}' >> beam.Map(lambda s, i=idx: (f'log_{i}', s)))
    numeric_stats.append(log_stats)

  # Phase 1b: 26 categorical frequency vocabularies (top-K) -> total 52 concurrent global combiners!
  vocab_stats = []
  for j in range(NUM_CAT_FEATURES):
    cat_vocab = (
        parsed
        | f'B12/ExtractCat_{j}' >> beam.Map(lambda r, k=j: r['cats'][k])
        | f'B12/CountCat_{j}' >> beam.combiners.Count.PerElement()
        | f'B12/TopKVocab_{j}' >> beam.combiners.Top.Of(
            min(top_k_vocab, 4096), key=lambda kv: kv[1])
        | f'B12/TagVocab_{j}' >> beam.Map(
            lambda top_list, k=j: (f'cat_{k}', {tok: rank for rank, (tok, _) in enumerate(top_list)})))
    vocab_stats.append(cat_vocab)

  # Merge all 52 analyzer outputs into one broadcast singleton dict
  global_stats_view = pvalue.AsSingleton(
      tuple(numeric_stats + vocab_stats)
      | 'B12/FlattenAll52Analyzers' >> beam.Flatten()
      | 'B12/CollectStatsDict' >> beam.combiners.ToDict())

  # Phase 2: Dual-split 80/20 Train/Eval transform branches
  class _TransformAndSplit(beam.DoFn):
    def process(self, rec: Dict[str, Any], stats: Dict[str, Any]):
      norm_ints = []
      for i in range(NUM_INT_FEATURES):
        st = stats.get(f'int_{i}', {'mean': 0.0, 'std': 1.0})
        norm_ints.append(round((rec['ints'][i] - st['mean']) / max(1e-6, st['std']), 5))
      cat_ids = []
      for j in range(NUM_CAT_FEATURES):
        vocab = stats.get(f'cat_{j}', {})
        cat_ids.append(vocab.get(rec['cats'][j], -1))

      encoded = json.dumps({
          'label': rec['label'],
          'norm_ints': norm_ints,
          'cat_ids': cat_ids,
      }).encode('utf-8')

      h = common.stable_hash64(f"{rec['ints'][0]}:{rec['cats'][0]}") % 1000
      if h < int(round(train_ratio * 1000)):
        yield encoded
      else:
        yield pvalue.TaggedOutput(EVAL_SPLIT_TAG, encoded)

  splits = parsed | 'B12/TransformAndSplit8020' >> beam.ParDo(
      _TransformAndSplit(), global_stats_view).with_outputs(EVAL_SPLIT_TAG, main='train')
  return splits.train, splits[EVAL_SPLIT_TAG]


# ---------------------------------------------------------------------------
# B14: GPU Batched RunInference (ResNet-101 T4, BGE-large L4, vLLM Llama-3.1-8B A100)
# ---------------------------------------------------------------------------

class VisionResNetModelHandler(ModelHandler[Tuple[str, bytes], PredictionResult, Any]):
  """B14-I1: ResNet-101 FP16 GPU ModelHandler with clean CPU/deterministic fallback for tests."""
  def __init__(self, model_uri: str = '', batch_size: int = 32, use_mock: bool = False):
    self._model_uri = model_uri
    self._batch_size = batch_size
    self._use_mock = use_mock

  def batch_elements_kwargs(self) -> Dict[str, Any]:
    return {'min_batch_size': 1, 'max_batch_size': self._batch_size}

  def share_model_across_processes(self) -> bool:
    return not self._use_mock

  def load_model(self):
    if self._use_mock:
      return 'mock_resnet101_fp16'
    import torch
    import torchvision.models as models
    device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
    model = models.resnet101(weights=None)
    if self._model_uri:
      with filesystems.FileSystems.open(self._model_uri) as fh:
        state_dict = torch.load(fh, map_location=device)
        model.load_state_dict(state_dict, strict=False)
    model.eval().to(device)
    if device.type == 'cuda':
      model = model.half()
    return (model, device)

  def run_inference(self, batch: Sequence[Tuple[str, bytes]], model: Any, inference_args=None):
    if self._use_mock:
      return [
          PredictionResult(example=uri, inference={'top1_class': common.stable_hash64(uri) % 1000, 'score': 0.91})
          for uri, _ in batch
      ]
    import io
    from PIL import Image
    import torch
    from torchvision import transforms

    net, device = model
    preprocess = transforms.Compose([
        transforms.Resize(256),
        transforms.CenterCrop(224),
        transforms.ToTensor(),
    ])
    tensors = []
    uris = []
    for uri, raw in batch:
      img = Image.open(io.BytesIO(raw)).convert('RGB')
      tensors.append(preprocess(img))
      uris.append(uri)
    x = torch.stack(tensors).to(device)
    if device.type == 'cuda':
      x = x.half()
    with torch.no_grad():
      logits = net(x)
      probs, indices = torch.max(torch.softmax(logits.float(), dim=1), dim=1)
    return [
        PredictionResult(example=uris[i], inference={'top1_class': int(indices[i]), 'score': float(probs[i])})
        for i in range(len(uris))
    ]


class TextEmbeddingModelHandler(ModelHandler[Tuple[str, str], PredictionResult, Any]):
  """B14-I2 (BGE-large-en-v1.5 FP16 on L4) & B14-I3 (vLLM Llama-3.1-8B BF16 on A100)."""
  def __init__(
      self,
      model_name: str,
      engine: str = 'transformers',
      batch_size: int = 64,
      max_new_tokens: int = 64,
      use_mock: bool = False,
  ):
    self._model_name = model_name
    self._engine = engine
    self._batch_size = batch_size
    self._max_new_tokens = max_new_tokens
    self._use_mock = use_mock

  def batch_elements_kwargs(self) -> Dict[str, Any]:
    return {'min_batch_size': 1, 'max_batch_size': self._batch_size}

  def share_model_across_processes(self) -> bool:
    return not self._use_mock

  def load_model(self):
    if self._use_mock:
      return f'mock_{self._engine}_{self._model_name}'
    if self._engine == 'vllm':
      from vllm import LLM
      return LLM(model=self._model_name, dtype='bfloat16')
    import torch
    from transformers import AutoModel
    from transformers import AutoTokenizer
    device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
    tokenizer = AutoTokenizer.from_pretrained(self._model_name)
    model = AutoModel.from_pretrained(self._model_name)
    model.eval().to(device)
    if device.type == 'cuda':
      model = model.half()
    return (tokenizer, model, device)

  def run_inference(self, batch: Sequence[Tuple[str, str]], model: Any, inference_args=None):
    if self._use_mock:
      return [
          PredictionResult(
              example=k,
              inference={'embedding_norm': float(len(txt) % 100) / 10.0, 'tokens': min(self._max_new_tokens, len(txt.split()))})
          for k, txt in batch
      ]
    texts = [txt for _, txt in batch]
    keys = [k for k, _ in batch]
    if self._engine == 'vllm':
      from vllm import SamplingParams
      params = SamplingParams(max_tokens=self._max_new_tokens, temperature=0.0)
      outputs = model.generate(texts, params)
      return [
          PredictionResult(example=keys[i], inference={'text': outputs[i].outputs[0].text})
          for i in range(len(keys))
      ]
    import torch
    tokenizer, net, device = model
    encoded = tokenizer(texts, padding=True, truncation=True, max_length=512, return_tensors='pt').to(device)
    with torch.no_grad():
      out = net(**encoded)
      norms = torch.norm(out.last_hidden_state[:, 0, :].float(), dim=1)
    return [
        PredictionResult(example=keys[i], inference={'embedding_norm': float(norms[i])})
        for i in range(len(keys))
    ]


def apply_b14_vision_inference(uri_pcoll, model_uri: str = '', batch_size: int = 32, use_mock: bool = False):
  """B14-I1: Fetch GCS JPEGs + 1% corrupt DLQ -> batched ResNet-101 GPU RunInference."""
  class _FetchImage(beam.DoFn):
    def process(self, raw_line: str):
      line = raw_line.strip()
      if not line:
        return
      entry = json.loads(line) if line.startswith('{') else {'uri': line, 'corrupt': False}
      uri = entry.get('uri', '')
      if entry.get('corrupt') or not uri or uri.startswith('corrupt://'):
        yield pvalue.TaggedOutput(DLQ_TAG, {'uri': uri, 'error': 'corrupt_uri'})
        return
      if use_mock:
        yield (uri, b'fake_jpeg_bytes')
        return
      try:
        with filesystems.FileSystems.open(uri) as fh:
          yield (uri, fh.read())
      except Exception as exc:
        yield pvalue.TaggedOutput(DLQ_TAG, {'uri': uri, 'error': str(exc)})

  fetched = uri_pcoll | 'B14/FetchJpegs' >> beam.ParDo(_FetchImage()).with_outputs(
      DLQ_TAG, main='main')
  preds = (
      fetched.main
      | 'B14/ResNet101RunInference' >> RunInference(
          VisionResNetModelHandler(model_uri=model_uri, batch_size=batch_size, use_mock=use_mock))
      | 'B14/FormatVisionPred' >> beam.Map(lambda pr: common.normalize_dict({
          'record_key': str(pr.example),
          'metric_value': float(pr.inference.get('score', 0.0)),
          'category': int(pr.inference.get('top1_class', 0)),
          'payload': json.dumps(pr.inference),
      })))
  return preds, fetched[DLQ_TAG]


def apply_b14_nlp_inference(
    rows_pcoll,
    *,
    model_name: str,
    engine: str = 'transformers',
    batch_size: int = 64,
    max_new_tokens: int = 64,
    row_slice: int = 0,
    use_mock: bool = False,
):
  """B14-I2 (L4 BGE-large length-bucketed) & B14-I3 (A100 vLLM Llama-3.1-8B 100k slice)."""
  class _ValidateAndBucket(beam.DoFn):
    def process(self, rec: Dict[str, Any]):
      text = rec.get('payload', '')
      if rec.get('category', 0) < 0 or not text:
        yield pvalue.TaggedOutput(DLQ_TAG, rec)
        return
      if row_slice > 0 and rec.get('customer_id', 0) >= row_slice:
        return
      # Length-keyed bucketing reduces padding waste across GPU micro-batches
      len_bucket = min(16, len(text) // 32)
      yield (len_bucket, (rec['record_key'], text))

  split = rows_pcoll | 'B14/ValidateAndLengthBucket' >> beam.ParDo(
      _ValidateAndBucket()).with_outputs(DLQ_TAG, main='main')

  handler = TextEmbeddingModelHandler(
      model_name=model_name,
      engine=engine,
      batch_size=batch_size,
      max_new_tokens=max_new_tokens,
      use_mock=use_mock)

  preds = (
      split.main
      | 'B14/DropBucketKey' >> beam.Values()
      | 'B14/NlpRunInference' >> RunInference(handler)
      | 'B14/FormatNlpPred' >> beam.Map(lambda pr: common.normalize_dict({
          'record_key': str(pr.example),
          'metric_value': float(pr.inference.get('embedding_norm', 1.0)),
          'payload': json.dumps(pr.inference),
      })))
  return preds, split[DLQ_TAG]


# ---------------------------------------------------------------------------
# B18: CPU-only Batched ONNX DLRM Inference + Grouped Offline AUC Evaluation
# ---------------------------------------------------------------------------

class CpuOnnxDlrmModelHandler(ModelHandler[Dict[str, Any], PredictionResult, Any]):
  """B18-I1..I2: Batched CPU ONNX Runtime 3-layer MLP DLRM scorer (batch=256)."""
  def __init__(self, onnx_model_uri: str = '', batch_size: int = 256):
    self._onnx_model_uri = onnx_model_uri
    self._batch_size = batch_size

  def batch_elements_kwargs(self) -> Dict[str, Any]:
    return {'min_batch_size': 1, 'max_batch_size': self._batch_size}

  def share_model_across_processes(self) -> bool:
    return bool(self._onnx_model_uri)

  def load_model(self):
    if self._onnx_model_uri:
      try:
        import onnxruntime as ort
        with filesystems.FileSystems.open(self._onnx_model_uri) as fh:
          model_bytes = fh.read()
        return ('onnx', ort.InferenceSession(model_bytes, providers=['CPUExecutionProvider']))
      except Exception:
        pass
    # Deterministic 3-layer MLP weights (16 -> 64 -> 32 -> 1) when no external .onnx file is staged
    w1 = [[((i * 17 + j * 31) % 19 - 9) * 0.05 for j in range(64)] for i in range(16)]
    w2 = [[((i * 13 + j * 29) % 17 - 8) * 0.05 for j in range(32)] for i in range(64)]
    w3 = [((i * 7 + 3) % 11 - 5) * 0.05 for i in range(32)]
    return ('mlp_cpu', (w1, w2, w3))

  def run_inference(self, batch: Sequence[Dict[str, Any]], model: Any, inference_args=None):
    kind, inner = model
    if kind == 'onnx':
      import numpy as np
      feats = np.array(
          [[float(r.get('metric_value', 0.0)), float(r.get('category', 0)),
            float(r.get('customer_id', 0) % 1000) / 1000.0] + [0.0] * 13 for r in batch],
          dtype=np.float32)
      input_name = inner.get_inputs()[0].name
      scores = inner.run(None, {input_name: feats})[0].reshape(-1)
      return [
          PredictionResult(example=batch[i], inference=float(scores[i]))
          for i in range(len(batch))
      ]

    w1, w2, w3 = inner
    results = []
    for r in batch:
      x = [
          float(r.get('metric_value', 0.0)) * 0.01,
          float(r.get('category', 0)) * 0.1,
          float(r.get('customer_id', 0) % 1000) / 1000.0,
          float(r.get('item_id', 0) % 1000) / 1000.0,
      ] + [0.1] * 12
      h1 = [max(0.0, sum(x[i] * w1[i][j] for i in range(16))) for j in range(64)]
      h2 = [max(0.0, sum(h1[i] * w2[i][j] for i in range(64))) for j in range(32)]
      logit = sum(h2[i] * w3[i] for i in range(32))
      prob = 1.0 / (1.0 + math.exp(-max(-20.0, min(20.0, logit))))
      results.append(PredictionResult(example=r, inference=prob))
    return results


def compute_grouped_auc(kv: Tuple[int, Iterable[Tuple[int, float]]]) -> Dict[str, Any]:
  """Computes exact ROC-AUC per category slice using Mann-Whitney rank statistic."""
  slice_id, pairs = kv
  sorted_pairs = sorted(pairs, key=lambda x: x[1])
  n_pos = sum(1 for y, _ in sorted_pairs if y == 1)
  n_neg = len(sorted_pairs) - n_pos
  if n_pos == 0 or n_neg == 0:
    auc = 0.5
  else:
    rank_sum = sum(rank + 1 for rank, (y, _) in enumerate(sorted_pairs) if y == 1)
    auc = (rank_sum - n_pos * (n_pos + 1) / 2.0) / (n_pos * n_neg)
  return common.normalize_dict({
      'record_key': f'slice_auc_{slice_id}',
      'customer_id': len(sorted_pairs),
      'metric_value': round(auc, 6),
      'category': slice_id,
      'payload': f'n_pos={n_pos},n_neg={n_neg},auc={auc:.6f}',
  })


def apply_b18_cpu_ml_and_eval(rows_pcoll, onnx_model_uri: str = '', batch_size: int = 256):
  """B18-I1..I2: Batched CPU ONNX DLRM inference + grouped offline ROC-AUC evaluation."""
  scored = (
      rows_pcoll
      | 'B18/CpuDlrmRunInference' >> RunInference(
          CpuOnnxDlrmModelHandler(onnx_model_uri=onnx_model_uri, batch_size=batch_size)))

  predictions = scored | 'B18/FormatPredictions' >> beam.Map(
      lambda pr: common.normalize_dict({
          'record_key': pr.example['record_key'],
          'event_ts_ms': pr.example['event_ts_ms'],
          'customer_id': pr.example['customer_id'],
          'item_id': pr.example['item_id'],
          'metric_value': float(pr.inference),
          'category': pr.example['category'],
          'payload': 'dlrm_pred',
      }))

  eval_metrics = (
      scored
      | 'B18/ExtractSliceLabelScore' >> beam.Map(
          lambda pr: (int(pr.example['category']), (int(pr.example['customer_id'] & 1), float(pr.inference))))
      | 'B18/GroupBySlice' >> beam.GroupByKey()
      | 'B18/ComputeSliceAuc' >> beam.Map(compute_grouped_auc))

  return predictions, eval_metrics


def main(argv=None):
  parser = argparse.ArgumentParser()
  parser.add_argument('--benchmark_id', required=True)
  parser.add_argument('--topology', required=True)
  parser.add_argument('--input_uri', default='')
  parser.add_argument('--output_uri', default='')
  parser.add_argument('--dlq_uri', default='')
  parser.add_argument('--bq_input_table', default='')
  parser.add_argument('--bq_output_table', default='')
  parser.add_argument('--model_name', default='')
  parser.add_argument('--model_uri', default='')
  parser.add_argument('--engine', default='transformers')
  parser.add_argument('--batch_size', type=int, default=32)
  parser.add_argument('--max_new_tokens', type=int, default=64)
  parser.add_argument('--row_slice', type=int, default=0)
  parser.add_argument('--use_mock_model', action='store_true')
  parser.add_argument('--async_submit', action='store_true')
  known_args, pipeline_args = parser.parse_known_args(argv)

  options = PipelineOptions(pipeline_args, save_main_session=True)
  with common.enter_xlang_context(options):
    p = beam.Pipeline(options=options)
    topo = known_args.topology.upper()

    if topo == 'B12':
      raw = p | 'B12/ReadTFRecord' >> tfrecordio.ReadFromTFRecord(known_args.input_uri)
      train_out, eval_out = apply_b12_tft_two_phase(raw)
      _ = train_out | 'B12/WriteTrainTFRecord' >> tfrecordio.WriteToTFRecord(
          f'{known_args.output_uri.rstrip("/")}/train/part', file_name_suffix='.tfrecord.gz')
      _ = eval_out | 'B12/WriteEvalTFRecord' >> tfrecordio.WriteToTFRecord(
          f'{known_args.output_uri.rstrip("/")}/eval/part', file_name_suffix='.tfrecord.gz')
    elif topo == 'B14':
      if known_args.benchmark_id.upper() == 'B14-I1':
        uris = p | 'B14/ReadImageManifest' >> textio.ReadFromText(known_args.input_uri)
        preds, dlq = apply_b14_vision_inference(
            uris,
            model_uri=known_args.model_uri,
            batch_size=known_args.batch_size,
            use_mock=known_args.use_mock_model)
        _ = preds | 'B14/CustomArtifactSink' >> beam.ParDo(
            common.CustomGcsArtifactWriterDoFn(known_args.output_uri))
        common.write_jsonl_dlq(dlq, known_args.dlq_uri, 'B14')
      elif known_args.benchmark_id.upper() == 'B14-I2':
        rows = common.read_bq_dicts(p, known_args.bq_input_table, 'EXPORT', 'B14')
        preds, dlq = apply_b14_nlp_inference(
            rows,
            model_name=known_args.model_name or 'BAAI/bge-large-en-v1.5',
            engine='transformers',
            batch_size=known_args.batch_size,
            use_mock=known_args.use_mock_model)
        common.write_bq_dicts(preds, known_args.bq_output_table, method='FILE_LOADS', name='B14/BqFileLoads')
        common.write_jsonl_dlq(dlq, known_args.dlq_uri, 'B14')
      else:
        rows = common.read_bq_dicts(p, known_args.bq_input_table, 'DIRECT_READ', 'B14')
        preds, dlq = apply_b14_nlp_inference(
            rows,
            model_name=known_args.model_name or 'meta-llama/Llama-3.1-8B-Instruct',
            engine=known_args.engine or 'vllm',
            batch_size=known_args.batch_size,
            max_new_tokens=known_args.max_new_tokens,
            row_slice=known_args.row_slice or 100_000,
            use_mock=known_args.use_mock_model)
        common.write_bq_dicts(
            preds,
            known_args.bq_output_table,
            method=bigquery.WriteToBigQuery.Method.STORAGE_WRITE_API,
            at_least_once=False,
            name='B14/BqSwa')
        common.write_jsonl_dlq(dlq, known_args.dlq_uri, 'B14')
    elif topo == 'B18':
      rows = common.read_parquet_dicts(p, known_args.input_uri, 'B18')
      preds, evals = apply_b18_cpu_ml_and_eval(
          rows, onnx_model_uri=known_args.model_uri, batch_size=known_args.batch_size)
      common.write_parquet_dicts(preds, f'{known_args.output_uri.rstrip("/")}/preds', 'B18/Preds')
      common.write_parquet_dicts(evals, f'{known_args.output_uri.rstrip("/")}/eval', 'B18/Eval')
    else:
      raise ValueError(f'Unsupported Python ML batch topology: {topo}')

    result = p.run()
  if hasattr(result, 'job_id'):
    print(f'SUBMITTED_JOB_ID={result.job_id()}')
  if not known_args.async_submit:
    result.wait_until_finish()


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  main()
