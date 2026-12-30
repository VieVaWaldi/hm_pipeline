from types import SimpleNamespace

import pytest
import torch

from enrichment.dch_classification import dch_classifier
from enrichment.dch_classification.dch_classifier import SMALL_GPU_BATCH_SIZE, DchClassifier

TEXTS = ["bb", "a", "eeeee", "", "ccc", "dddd"]


class FakeTokenizer:
    """One token per character."""

    def __init__(self):
        self.batches = []

    def __len__(self):
        return 100

    def __call__(self, texts, **kwargs):
        if "broken" in texts:
            raise ValueError("cannot tokenise")
        self.batches.append(texts)
        width = max(map(len, texts))
        mask = torch.tensor([[1.0] * len(text) + [0.0] * (width - len(text)) for text in texts])
        return {"input_ids": mask, "attention_mask": mask}


class FakeModel(torch.nn.Module):
    """The score only depends on the length of the text."""

    def __init__(self):
        super().__init__()
        self.weight = torch.nn.Parameter(torch.ones(1))
        self.config = SimpleNamespace(vocab_size=100)

    def forward(self, input_ids, attention_mask):
        length = attention_mask.sum(dim=1)
        return SimpleNamespace(logits=torch.stack([torch.zeros_like(length), length], dim=1))


def expected_score(text):
    return torch.sigmoid(torch.tensor(float(len(text)))).item()


def test_batches_by_length_and_returns_the_input_order():
    tokenizer = FakeTokenizer()
    scores = DchClassifier(FakeModel(), tokenizer, batch_size=2, prefetch=1).enrich(TEXTS)
    assert scores == pytest.approx([expected_score(text) for text in TEXTS])
    assert tokenizer.batches == [["eeeee", "dddd"], ["ccc", "bb"], ["a", ""]]


def test_no_texts():
    assert DchClassifier(FakeModel(), FakeTokenizer()).enrich([]) == []


def test_tokeniser_error_is_raised():
    with pytest.raises(ValueError, match="cannot tokenise"):
        DchClassifier(FakeModel(), FakeTokenizer(), batch_size=1).enrich([*TEXTS, "broken"])


@pytest.mark.parametrize("gigabytes, batch_size", [(42, SMALL_GPU_BATCH_SIZE), (85, dch_classifier.DEFAULT_BATCH_SIZE)])
def test_batch_size_follows_the_gpu_memory(monkeypatch, gigabytes, batch_size):
    gpu = SimpleNamespace(name="fake", total_memory=gigabytes * 1e9)
    model = FakeModel()
    monkeypatch.setattr(model, "to", lambda device: model)
    monkeypatch.setattr(dch_classifier, "get_settings", lambda: SimpleNamespace(env="prod"))
    monkeypatch.setattr(torch.cuda, "is_available", lambda: True)
    monkeypatch.setattr(torch.cuda, "get_device_properties", lambda index: gpu)
    monkeypatch.setattr(dch_classifier.BertTokenizerFast, "from_pretrained", lambda name: FakeTokenizer())
    monkeypatch.setattr(dch_classifier.BertForSequenceClassification, "from_pretrained", lambda path: model)
    assert DchClassifier.load("model")._batch_size == batch_size


def test_refuses_a_tokenizer_without_the_words_of_the_model(monkeypatch):
    model = FakeModel()
    model.config.vocab_size = 30_522
    monkeypatch.setattr(dch_classifier, "get_settings", lambda: SimpleNamespace(env="dev"))
    monkeypatch.setattr(dch_classifier.BertTokenizerFast, "from_pretrained", lambda name: FakeTokenizer())
    monkeypatch.setattr(dch_classifier.BertForSequenceClassification, "from_pretrained", lambda path: model)
    with pytest.raises(RuntimeError, match="tokenizer knows 100 words"):
        DchClassifier.load("model")
