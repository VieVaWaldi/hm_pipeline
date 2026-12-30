"""
DCH (Digital Cultural Heritage) classifier — pure Enricher, no duckdb or
pipeline-table knowledge. Runs a fine-tuned BERT model over batches of text
and returns P(is DCH) per text, same order as the input.

Architecture:
  - Background thread: tokenises in-memory texts into CPU tensors, a few batches ahead
  - Main thread: runs GPU inference (bf16 AMP, eager mode)
This overlaps CPU tokenisation with GPU inference within one `enrich()` call.
Resumability across process restarts is the caller's job (see run.py) — this
class has no notion of ids or persistence, just text in, probability out.
"""

import logging
import os
from concurrent.futures import ThreadPoolExecutor
from typing import Iterable, List

import numpy as np
import torch
from torch.amp import autocast
from transformers import BertForSequenceClassification, BertTokenizerFast

from common.config.settings import get_settings
from enrichment.interface import Enricher

DEFAULT_BATCH_SIZE = 2048  # sequences per GPU forward pass — eager mode (no torch.compile) needs <10GB for FFN intermediate
SMALL_GPU_BATCH_SIZE = 1024  # for the 40 GB cards
DEFAULT_MAX_LENGTH = 512  # BERT max tokens
DEFAULT_PREFETCH = 4  # tokenised batches buffered ahead of GPU


class DchClassifier(Enricher[str, float]):
    """Enricher[str, float]. `.enrich(texts)` returns one P(is DCH) score per
    text, same order as input — safe to zip back against ids by the caller."""

    def __init__(
        self,
        model: BertForSequenceClassification,
        tokenizer: BertTokenizerFast,
        batch_size: int = DEFAULT_BATCH_SIZE,
        max_length: int = DEFAULT_MAX_LENGTH,
        prefetch: int = DEFAULT_PREFETCH,
    ):
        self._model = model
        self._tokenizer = tokenizer
        self._batch_size = batch_size
        self._max_length = max_length
        self._prefetch = prefetch
        self._device = next(model.parameters()).device
        self._amp_dtype = (
            torch.bfloat16
            if self._device.type == "cuda" and torch.cuda.is_bf16_supported()
            else torch.float16
        )

    @classmethod
    def load(cls, model_path, **kwargs) -> "DchClassifier":
        if get_settings().env == "dev":
            device = torch.device("cpu")
        else:
            if not torch.cuda.is_available():
                raise RuntimeError("No CUDA GPU detected. Submit this job to a GPU node.")
            device = torch.device("cuda")
            props = torch.cuda.get_device_properties(0)
            logging.info(f"GPU: {props.name}  VRAM={props.total_memory / 1e9:.1f} GB  CUDA {torch.version.cuda}")
            if props.total_memory < 60e9:
                kwargs.setdefault("batch_size", SMALL_GPU_BATCH_SIZE)

        logging.info("Loading tokenizer (bert-base-uncased)...")
        tokenizer = BertTokenizerFast.from_pretrained("bert-base-uncased")

        logging.info(f"Loading model from {model_path} ...")
        model = BertForSequenceClassification.from_pretrained(str(model_path))
        # Offline and not in the cache, transformers returns an empty tokenizer without an error. The model then sees no words.
        if len(tokenizer) != model.config.vocab_size:
            raise RuntimeError(
                f"The tokenizer knows {len(tokenizer):,} words, the model {model.config.vocab_size:,}. bert-base-uncased is "
                f"probably missing in the Hugging Face cache (HF_HOME={os.environ.get('HF_HOME', 'not set')})."
            )
        model.to(device)
        model.eval()

        return cls(model, tokenizer, **kwargs)

    def enrich(self, items: Iterable[str]) -> List[float]:
        """Blocks until every text in `items` has been scored. Truncates each
        text to 50k chars before tokenising (matches the original BERT-input
        cap — well above MAX_LENGTH tokens, just bounds tokeniser CPU cost)."""
        texts = [(text or "")[:50_000] for text in items]
        # A batch costs as many tokens as its longest text, so texts of similar length go together.
        # Longest first: too little GPU memory shows in the first batch.
        order = sorted(range(len(texts)), key=lambda i: len(texts[i]), reverse=True)
        batches = [order[i : i + self._batch_size] for i in range(0, len(order), self._batch_size)]
        probs = np.zeros(len(texts), dtype=np.float32)
        with ThreadPoolExecutor(max_workers=1) as tokeniser:
            encodings = tokeniser.map(lambda batch: self._tokenise([texts[i] for i in batch]), batches, buffersize=self._prefetch)
            for batch, encoded in zip(batches, encodings):
                probs[batch] = self._infer_batch(encoded)
        return probs.tolist()

    def _tokenise(self, texts: List[str]):
        return self._tokenizer(texts, padding=True, truncation=True, max_length=self._max_length, return_tensors="pt")

    def _infer_batch(self, encoded) -> np.ndarray:
        input_ids = encoded["input_ids"].to(self._device, non_blocking=True)
        attention_mask = encoded["attention_mask"].to(self._device, non_blocking=True)
        with torch.no_grad():
            if self._device.type == "cuda":
                with autocast("cuda", dtype=self._amp_dtype):
                    logits = self._model(input_ids, attention_mask=attention_mask).logits
            else:
                logits = self._model(input_ids, attention_mask=attention_mask).logits
            return torch.softmax(logits.float(), dim=1)[:, 1].cpu().numpy()
