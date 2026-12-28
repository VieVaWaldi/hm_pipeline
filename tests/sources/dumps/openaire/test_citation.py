"""
Runs the OpenAIRE loader and staging on a tiny dump in tmp_path. Checks the `citation` table of both, and that
the loader stops when the fields of the dump changed.

    ENV=dev uv run pytest tests/sources/dumps/openaire/test_citation.py
"""

import gzip
import json

import duckdb
import pytest

from sources.dumps.openaire import loader, staging as openaire_staging
from sources.dumps.openaire.schema import WORK_NOT_LOADED

ORGANIZATION = {
    "id": "o1", "legalName": "Org", "legalShortName": "O", "websiteUrl": "https://o.org", "alternativeNames": ["Organisation"],
    "country": {"code": "DE"}, "pids": [{"scheme": "ROR", "value": "r1"}],
}
PROJECT = {
    "id": "p1", "code": "g1", "title": "Project", "acronym": "P", "websiteUrl": "https://p.org", "startDate": "2020-01-01",
    "endDate": "2021-01-01", "callIdentifier": "c", "keywords": "k", "openAccessMandateForPublications": True,
    "openAccessMandateForDataset": False, "subjects": ["s"], "fundings": [{"fundingStream": {"id": "EC::H2020"}}],
    "summary": "Summary", "pids": [{"scheme": "doi", "value": "10.1/p"}], "granted": {"currency": "EUR"},
    "h2020Programmes": None, "indicators": None,
}
WORK = {
    "id": "w1", "mainTitle": "Work", "publicationDate": "2020-01-01", "publisher": "Pub", "openAccessColor": "gold", "isGreen": True,
    "isInDiamondJournal": False, "publiclyFunded": True, "language": {"code": "eng"}, "bestAccessRight": {"code": "c"},
    "authors": [{"fullName": "A"}], "subjects": [{"subject": {"value": "s"}}], "descriptions": ["Text"],
    "pids": [{"scheme": "doi", "value": "10.1/w"}], "sources": ["s"], "formats": ["pdf"], "instances": [{"type": "Article"}],
    "indicators": {"citationImpact": {"citationCount": 1, "influence": 0.1}, "usageCounts": {"views": 1}},
    "countries": [{"code": "DE"}], "container": {"name": "Journal"}, "contributors": None, "dateOfCollection": None, "embargoEndDate": None,
    "lastUpdateTimeStamp": 1, "originalIds": ["w"], "subTitle": None, "type": "publication", **dict.fromkeys(WORK_NOT_LOADED),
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


@pytest.fixture
def paths(tmp_path, monkeypatch):
    """A complete tiny dump, and where the loader and the staging write to."""
    dump, raw, staging = tmp_path / "dump", tmp_path / "raw.duckdb", tmp_path / "staging.duckdb"
    _write(dump, "organization", [ORGANIZATION])
    _write(dump, "project", [PROJECT])
    _write(dump, "publication", [WORK, {**WORK, "id": "w2"}])
    _write(dump, "product_hasAuthorInstitution", [_relation("w1", "product", "o1", "organization", "hasAuthorInstitution", "affiliation")])
    _write(dump, "project_produces", [_relation("p1", "project", "w1", "product", "produces", "outcome")])
    _write(dump, "project_hasParticipant", [_relation("p1", "project", "o1", "organization", "hasParticipant", "participation")])
    _write(dump, "product_Cites", [_cites("w1", "w2"), _cites("w1", "dataset")])
    _write(dump, "product_Cites", [_cites("dataset", "w1")], part=1)
    config = {"openaire_dump": {"path_raw": str(dump), "path_duck": str(raw), "path_duck_staging": str(staging)}}
    monkeypatch.setattr(loader, "get_dumps_paths", lambda: config)
    monkeypatch.setattr(openaire_staging, "get_dumps_paths", lambda: config)
    return dump, raw, staging


def test_citation_from_dump_to_staging(paths):
    _, raw, staging = paths

    loader.run_loader(limit=1, threads=2)
    assert _citations(raw) == [("w1", "dataset"), ("w1", "w2")]  # first file only

    loader.run_loader(threads=2)
    assert _citations(raw) == [("dataset", "w1"), ("w1", "dataset"), ("w1", "w2")]

    openaire_staging.run_staging(threads=2)
    assert _citations(staging) == duckdb.sql("SELECT hash('w1'), hash('w2')").fetchall()


def test_changed_fields_stop_the_load(paths, caplog):
    dump, raw, _ = paths
    raw.write_bytes(b"existing database")
    _write(dump, "organization", [{**ORGANIZATION, "newField": 1}])
    _write(dump, "publication", [{field: value for field, value in WORK.items() if field != "publisher"}])

    with pytest.raises(SystemExit) as stopped:
        loader.run_loader(threads=2)

    assert stopped.value.code == 1
    assert "organization: not in schema.py: ['newField'], not in the files: []" in caplog.text
    assert "publication: not in schema.py: [], not in the files: ['publisher']" in caplog.text
    assert raw.read_bytes() == b"existing database"
