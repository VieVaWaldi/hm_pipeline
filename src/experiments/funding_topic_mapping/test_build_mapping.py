"""Tests for build_mapping.py's own logic — variant text building and the topic -> latest-projects
lookup — plus the new TfidfTopicClassifier.classify_batch_topk it relies on, using a tiny synthetic
topic/project set instead of the real model/parquet (same pattern as
pipelines.core_v4.enrichment.test_topic_modelling)."""

import random

import duckdb
import pandas as pd
import pytest

from enrichment.topic_modelling.classifier import TfidfTopicClassifier
from experiments.funding_topic_mapping.build_mapping import (
    build_mapping,
    build_variants,
    latest_projects_for_topic,
)
import experiments.funding_topic_mapping.build_mapping as build_mapping_module

TOPICS = pd.DataFrame(
    {
        "topic_id": [100, 200],
        "keywords": ["museum; heritage; archive; digital culture", "quantum; qubit; algorithm; computing"],
        "summary": [
            "Digital archives and cultural heritage in museums and culture.",
            "Quantum computing algorithms and qubit hardware research.",
        ],
    }
)
WORDS = " ".join(TOPICS.keywords) + " " + " ".join(TOPICS.summary) + " project study european research"


def random_texts(n, seed=0):
    rng = random.Random(seed)
    vocab = WORDS.replace(";", " ").replace(".", " ").split()
    return [" ".join(rng.choices(vocab, k=rng.randint(5, 40))) for _ in range(n)]


@pytest.fixture(scope="module")
def classifier():
    return TfidfTopicClassifier.build(TOPICS, random_texts(60, seed=1))


def test_build_variants():
    opp = {
        "title": "AI for heritage",
        "scope": "Scope text about digital heritage.",
        "expected_outcome": "Outcome text.",
        "expected_impact": "Impact text.",
        "full_text": "AI for heritage Scope text about digital heritage. Outcome text. Impact text.",
        "destination_description": "Destination.",
        "keywords": ["heritage", "AI"],
    }
    variants = build_variants(opp)
    assert variants["title_scope"] == "AI for heritage Scope text about digital heritage."
    assert "Outcome text." in variants["title_scope_outcome_impact"]
    assert "Impact text." in variants["title_scope_outcome_impact"]
    assert "Destination." in variants["all"]
    assert "heritage" in variants["all"]


def test_classify_batch_topk_ranks_best_first(classifier):
    predictions = classifier.classify_batch_topk(
        ["museum heritage archive digital culture", ""], k=2
    )
    heritage_preds, empty_preds = predictions
    assert [p.topic_id for p in heritage_preds][0] == 100
    assert len(heritage_preds) <= 2
    assert empty_preds == []


def test_latest_projects_for_topic(monkeypatch, tmp_path):
    projects = pd.DataFrame(
        [
            {"id": 1, "title": "Old project", "year": 2010, "topic_id": 42},
            {"id": 2, "title": "New project", "year": 2023, "topic_id": 42},
            {"id": 3, "title": "Other topic", "year": 2024, "topic_id": 99},
        ]
    )
    parquet_path = tmp_path / "projects.parquet"
    projects.to_parquet(parquet_path)
    monkeypatch.setattr(build_mapping_module, "PROJECTS_GLOB", parquet_path)

    con = duckdb.connect()
    try:
        rows = latest_projects_for_topic(con, 42, limit=5)
    finally:
        con.close()

    assert [r["id"] for r in rows] == [2, 1]  # newest first, topic 99 excluded


def test_build_mapping_end_to_end(classifier, monkeypatch):
    topic_names = {100: "Cultural heritage", 200: "Quantum computing"}
    projects = pd.DataFrame([{"id": 10, "title": "Heritage project", "year": 2020, "topic_id": 100}])

    def fake_latest(con, topic_id, limit):
        rows = projects[projects["topic_id"] == topic_id].sort_values("year", ascending=False).head(limit)
        return rows[["id", "title", "year"]].to_dict("records")

    monkeypatch.setattr(build_mapping_module, "latest_projects_for_topic", fake_latest)

    opps = [
        {
            "identifier": "abc",
            "call_identifier": "CALL-1",
            "title": "Heritage preservation call",
            "url": "https://example.org",
            "scope": "museum archive digital heritage culture",
            "expected_outcome": "",
            "expected_impact": "",
            "full_text": "museum archive digital heritage culture",
            "destination_description": "",
            "keywords": [],
        }
    ]
    con = duckdb.connect()
    try:
        results = build_mapping(opps, classifier, topic_names, con, k=1, sample_projects=1)
    finally:
        con.close()

    top = results[0]["variants"]["title_scope"][0]
    assert top["topic_id"] == 100
    assert top["sample_projects"][0]["id"] == 10
