"""
Runs the OpenAIRE loader and staging on a tiny dump in tmp_path and checks the `citation` table of both.

    ENV=dev uv run pytest tests/sources/dumps/openaire/test_citation.py
"""

import gzip
import json
import runpy
import sys

import duckdb

from common.config import dumps
from sources.dumps.openaire import loader

ORGANIZATION = {
    "id": "o1", "legalName": "Org", "legalShortName": "O", "websiteUrl": "https://o.org", "alternativeNames": ["Organisation"],
    "country": {"code": "DE"}, "pids": [{"scheme": "ROR", "value": "r1"}],
}
PROJECT = {
    "id": "p1", "code": "g1", "title": "Project", "acronym": "P", "websiteUrl": "https://p.org", "startDate": "2020-01-01",
    "endDate": "2021-01-01", "callIdentifier": "c", "keywords": "k", "openAccessMandateForPublications": True,
    "openAccessMandateForDataset": False, "subjects": ["s"], "fundings": [{"fundingStream": {"id": "EC::H2020"}}],
    "summary": "Summary", "pids": [{"scheme": "doi", "value": "10.1/p"}], "granted": {"currency": "EUR"},
}
WORK = {
    "mainTitle": "Work", "publicationDate": "2020-01-01", "publisher": "Pub", "openAccessColor": "gold", "isGreen": True,
    "isInDiamondJournal": False, "publiclyFunded": True, "language": {"code": "eng"}, "bestAccessRight": {"code": "c"},
    "authors": [{"fullName": "A"}], "subjects": [{"subject": {"value": "s"}}], "descriptions": ["Text"],
    "pids": [{"scheme": "doi", "value": "10.1/w"}], "sources": ["s"], "formats": ["pdf"], "instances": [{"type": "Article"}],
    "indicators": {"citationImpact": {"citationCount": 1, "influence": 0.1}, "usageCounts": {"views": 1}},
    "countries": [{"code": "DE"}], "container": {"name": "Journal"},
}


def _relation(source, source_type, target, target_type, name, rel_type):
    return {
        "provenance": {"provenance": "Inferred by OpenAIRE", "trust": "0.6"}, "relType": {"name": name, "type": rel_type},
        "source": source, "sourceType": source_type, "target": target, "targetType": target_type, "validated": False,
    }


def _cites(citing, cited):
    return _relation(citing, "product", cited, "product", "Cites", "citation")


def _write(dump, folder, rows, part=0):
    (dump / folder).mkdir(parents=True, exist_ok=True)
    with gzip.open(dump / folder / f"part-{part:05}.json.gz", "wt") as f:
        f.writelines(json.dumps(row) + "\n" for row in rows)


def _citations(db):
    with duckdb.connect(str(db), read_only=True) as con:
        return sorted(con.execute("SELECT * FROM citation").fetchall())


def test_citation_from_dump_to_staging(tmp_path, monkeypatch):
    dump, raw, staging = tmp_path / "dump", tmp_path / "raw.duckdb", tmp_path / "staging.duckdb"
    _write(dump, "organization", [ORGANIZATION])
    _write(dump, "project", [PROJECT])
    _write(dump, "publication", [{"id": "w1", **WORK}, {"id": "w2", **WORK}])
    _write(dump, "product_hasAuthorInstitution", [_relation("w1", "product", "o1", "organization", "hasAuthorInstitution", "affiliation")])
    _write(dump, "project_produces", [_relation("p1", "project", "w1", "product", "produces", "outcome")])
    _write(dump, "project_hasParticipant", [_relation("p1", "project", "o1", "organization", "hasParticipant", "participation")])
    _write(dump, "product_Cites", [_cites("w1", "w2"), _cites("w1", "dataset")])
    _write(dump, "product_Cites", [_cites("dataset", "w1")], part=1)
    config = {"openaire_dump": {"path_raw": str(dump), "path_duck": str(raw), "path_duck_staging_v4": str(staging)}}
    monkeypatch.setattr(loader, "get_dumps_paths", lambda: config)
    monkeypatch.setattr(dumps, "get_dumps_paths", lambda: config)
    monkeypatch.setattr(sys, "argv", ["staging"])

    loader.run_loader(limit=1, threads=2)
    assert _citations(raw) == [("w1", "dataset"), ("w1", "w2")]  # first file only

    loader.run_loader(threads=2)
    assert _citations(raw) == [("dataset", "w1"), ("w1", "dataset"), ("w1", "w2")]

    runpy.run_module("sources.dumps.openaire.staging")  # the script runs at import
    assert _citations(staging) == duckdb.sql("SELECT hash('w1'), hash('w2')").fetchall()
