import shutil
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest

from pipelines.core_v4 import assemble as asm
from pipelines.core_v4.assemble import AssembleError, assemble
from tests.pipelines.core_v4.staging_fixture import make_staging_fixture, project_id, work_id
from pipelines.core_v4.enrichment.fingerprint import staging_stamp
from pipelines.core_v4.enrichment.side_outputs import SCHEMAS, Shard, SideOutput

MEM = 4000  # small dev budget: memory_limit = max(mem - headroom, mem / 2)


def org_id(i: int) -> int:
    return duckdb.sql(f"SELECT hash('o{i}')").fetchone()[0]


def stamp_of(staging_path, entity):
    con = duckdb.connect(str(staging_path), read_only=True)
    try:
        return staging_stamp(con, entity)
    finally:
        con.close()


def side(root, name, entity, rows, complete=True, stamp="staging", shard=Shard()):
    """Writes a fake side output: rows are dicts of the schema's columns. Its `_SUCCESS` carries the fingerprint of the
    staging next to the side-output root (tmp_path/staging.duckdb), like a real enrichment run; stamp=None: legacy marker."""
    out = SideOutput(root, name, entity, shard)
    out.begin()
    if rows:
        cols = {f.name: pa.array([r.get(f.name) for r in rows], f.type) for f in SCHEMAS[name]}
        out.write(pa.table(cols))
    if stamp == "staging":
        stamp = stamp_of(Path(root).parent / "staging.duckdb", entity)
    if complete:
        out.finish(stamp)
    return out


@pytest.fixture
def staging(tmp_path):
    path = make_staging_fixture(tmp_path / "staging.duckdb")
    con = duckdb.connect(str(path))
    # OpenAIRE's own label, which must survive next to the detected language
    con.execute("ALTER TABLE work ADD COLUMN language STRUCT(code VARCHAR, label VARCHAR)")
    con.execute("UPDATE work SET language = {'code': 'und', 'label': 'Undetermined'}")
    con.execute("UPDATE organization SET geolocation = {'lat': 1.0, 'lon': 2.0}, geolocation_source = 'ror' WHERE legalName = 'Org 1'")
    con.execute(
        "CREATE TABLE relation (source UBIGINT, sourceType VARCHAR, target UBIGINT, targetType VARCHAR,"
        " relType STRUCT(name VARCHAR, type VARCHAR), provenance STRUCT(provenance VARCHAR, trust VARCHAR),"
        " validated BOOLEAN, cordis_ec_contribution DOUBLE, cordis_type VARCHAR)"
    )
    rels = [
        (project_id(1), "project", org_id(1), "organization", "hasParticipant"),
        (project_id(2), "project", org_id(2), "organization", "hasParticipant"),
        (project_id(1), "project", work_id(1), "product", "produces"),
        (work_id(1), "product", org_id(1), "organization", "hasAuthorInstitution"),
        (work_id(2), "product", org_id(2), "organization", "hasAuthorInstitution"),
    ]
    for s, st, t, tt, name in rels:
        con.execute(
            "INSERT INTO relation VALUES (?, ?, ?, ?, {'name': ?, 'type': 'x'}, NULL, NULL, NULL, NULL)", [s, st, t, tt, name]
        )
    con.execute("CREATE TABLE citation (citing UBIGINT, cited UBIGINT)")
    con.execute("INSERT INTO citation VALUES (?, ?)", [work_id(1), work_id(2)])
    con.close()
    return path


@pytest.fixture
def oa_topics(tmp_path):
    path = tmp_path / "oa_topics_raw.duckdb"
    con = duckdb.connect(str(path))
    con.execute(
        "CREATE TABLE oa_topics_raw (topic_id BIGINT, topic_name VARCHAR, subfield_id BIGINT, subfield_name VARCHAR,"
        " field_id BIGINT, field_name VARCHAR, domain_id BIGINT, domain_name VARCHAR, keywords JSON, summary VARCHAR,"
        " wikipedia_url VARCHAR)"
    )
    con.execute("INSERT INTO oa_topics_raw VALUES (10001, 'Geology', 1901, 'Geochem', 19, 'Earth', 3, 'Physical', '[\"a\",\"b\"]', 's', 'u')")
    con.execute("INSERT INTO oa_topics_raw VALUES (10002, 'Chemistry', 1902, 'Phys chem', 19, 'Earth', 3, 'Physical', NULL, NULL, NULL)")
    con.close()
    return path


@pytest.fixture
def enrich(tmp_path):
    """A complete set of fake side outputs for both entities and the organization enrichments."""
    root = tmp_path / "enrich"
    p1, p2, p3 = project_id(1), project_id(2), project_id(3)
    w1, w2, w3, w4 = (work_id(i) for i in (1, 2, 3, 4))
    side(root, "nllb", "project", [
        {"id": p1, "field": "title", "text_en": "Digital Heritage Platform", "src_lang": "deu_Latn"},
        {"id": p1, "field": "summary", "text_en": "A project about digital archives.", "src_lang": "deu_Latn"},
        {"id": p3, "field": "title", "text_en": "Title only", "src_lang": "fra_Latn"},
    ])
    side(root, "nllb/seen", "project", [])
    side(root, "language", "work", [
        {"id": w1, "language": "eng_Latn", "confidence": 0.9},
        {"id": w2, "language": "eng_Latn", "confidence": 0.8},
        {"id": w3, "language": "deu_Latn", "confidence": 0.7},
        {"id": w4, "language": None, "confidence": 0.0},  # no text
    ])
    side(root, "topics", "project", [
        {"id": p1, "topic_id": 10001, "score": 0.9},
        {"id": p1, "topic_id": 10002, "score": 0.3},
        {"id": p2, "topic_id": 10002, "score": 0.5},
        {"id": project_id(99), "topic_id": 10001, "score": 0.1},  # not in staging
    ])
    side(root, "topics", "work", [{"id": w1, "topic_id": 10001, "score": 0.7}])
    side(root, "theme", "project", [{"id": p1, "theme": "Digital"}])
    side(root, "dch", "project", [{"id": p1, "is_ch": True, "pred": 0.95}, {"id": p2, "is_ch": False, "pred": 0.1}])
    side(root, "dch", "work", [{"id": w2, "is_ch": True, "pred": 0.8}])
    side(root, "minorities", "project", [{"id": p2, "minority_qid": ["Q1", "Q2"]}])
    side(root, "pillars", "project", [{"id": p1, "pillars": 0b10101}])
    side(root, "geolocation", "organization", [
        {"id": org_id(1), "lat": 50.0, "lon": 60.0, "geolocation_source": "mapbox"},  # staging has coordinates: ignored
        {"id": org_id(2), "lat": 51.5, "lon": -0.1, "geolocation_source": "mapbox_temporary"},
    ])
    side(root, "regions", "organization", [{"id": org_id(1), "region": "Central Europe"}, {"id": org_id(2), "region": "Western Europe"}])
    return root


def run(entity, staging, enrich, oa_topics, out, **kw):
    kw.setdefault("mem_mb", MEM)
    kw.setdefault("threads", 2)
    return assemble(entity, staging, enrich, out, oa_topics_db=oa_topics, **kw)


def rows(path, sql):
    con = duckdb.connect(str(path), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def tables(path):
    return {r[0] for r in rows(path, "SHOW TABLES")}


# ---- projects ------------------------------------------------------------------------------
def test_project_file_contents(tmp_path, staging, enrich, oa_topics):
    out = tmp_path / "gold" / "projects.duckdb"
    stats = run("project", staging, enrich, oa_topics, out)
    assert tables(out) == {"project", "organization", "relation", "topic", "relation_topic"}
    assert stats["project"]["rows"] == 4

    got = {
        r[0]: r[1:]
        for r in rows(out, "SELECT openaireId, title, summary, is_translated, is_ch, pred, minority_qid, pillars, theme FROM project")
    }
    assert got["p1"] == ("Digital Heritage Platform", "A project about digital archives.", True, True, pytest.approx(0.95), [], 0b10101, "Digital")
    # p2: nothing translated, keeps the original text; dch + minorities but no pillars/theme
    assert got["p2"] == ("Sustainable inclusive cities", "Resilient urban planning for everyone.", False, False, pytest.approx(0.1), ["Q1", "Q2"], 0, None)
    # p3: only the title was translated, summary is NULL and stays NULL; no dch row: NULL
    assert got["p3"] == ("Title only", None, True, None, None, [], 0, None)
    # p4: untouched by every enrichment: defaults
    assert got["p4"] == (None, None, False, None, None, [], 0, None)
    # untouched staging columns keep their position and values
    cols = [r[0] for r in rows(out, "SELECT column_name FROM information_schema.columns WHERE table_name = 'project' ORDER BY ordinal_position")]
    assert cols[:8] == ["id", "openaireId", "title", "summary", "acronym", "keywords", "subjects", "doi"]
    assert cols[8:] == ["is_translated", "is_ch", "pred", "minority_qid", "pillars", "theme"]
    types = dict(rows(out, "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'project'"))
    assert types["pillars"] == "UTINYINT" and types["pred"] == "FLOAT" and types["minority_qid"] == "VARCHAR[]"
    assert rows(out, "SELECT acronym FROM project WHERE openaireId = 'p1'") == [("DKP",)]


def test_no_work_rows_in_project_file_and_vice_versa(tmp_path, staging, enrich, oa_topics):
    pout, wout = tmp_path / "projects.duckdb", tmp_path / "works.duckdb"
    run("project", staging, enrich, oa_topics, pout)
    run("work", staging, enrich, oa_topics, wout)
    assert not {"work", "citation"} & tables(pout) and "project" not in tables(wout)
    assert tables(wout) == {"work", "relation", "citation", "relation_topic"}  # topic + organization live in the projects file

    # project file: project<->organization only; works file: everything a product touches
    prel = rows(pout, "SELECT sourceType, targetType FROM relation ORDER BY 1, 2")
    assert prel == [("project", "organization")] * 2
    wrel = rows(wout, "SELECT sourceType, targetType FROM relation ORDER BY 1, 2")
    assert wrel == [("product", "organization")] * 2 + [("project", "product")]

    assert rows(wout, "SELECT citing, cited FROM citation") == [(work_id(1), work_id(2))]

    assert {r[0] for r in rows(pout, "SELECT DISTINCT type FROM relation_topic")} == {"project"}
    assert {r[0] for r in rows(wout, "SELECT DISTINCT type FROM relation_topic")} == {"work"}


def test_relation_topic_and_topic_table(tmp_path, staging, enrich, oa_topics):
    out = tmp_path / "projects.duckdb"
    run("project", staging, enrich, oa_topics, out)
    got = sorted(rows(out, "SELECT s.openaireId, rt.topic_id, rt.score, rt.type, rt.created_at IS NOT NULL FROM relation_topic rt JOIN project s ON s.id = rt.source_id"))
    assert got == [("p1", 10001, pytest.approx(0.9), "project", True), ("p1", 10002, pytest.approx(0.3), "project", True),
                   ("p2", 10002, pytest.approx(0.5), "project", True)]
    # the topic id of a project that is not in staging was dropped
    assert rows(out, "SELECT count(*) FROM relation_topic") == [(3,)]

    assert rows(out, "SELECT id, subfield_id, field_id, domain_id, topic_name, keywords FROM topic ORDER BY id") == [
        (10001, "1901", "19", "3", "Geology", '["a","b"]'),
        (10002, "1902", "19", "3", "Chemistry", None),
    ]
    types = dict(rows(out, "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'topic'"))
    assert types["id"] == "INTEGER" and types["created_at"] == "TIMESTAMP"


def test_organization_region_and_geolocation_overlay_only_where_null(tmp_path, staging, enrich, oa_topics):
    out = tmp_path / "projects.duckdb"
    stats = run("project", staging, enrich, oa_topics, out)
    got = {r[0]: r[1:] for r in rows(out, "SELECT legalName, geolocation, geolocation_source, region FROM organization")}
    # Org 1 had ROR coordinates in staging: the Mapbox row must not touch them
    assert got["Org 1"] == ({"lat": 1.0, "lon": 2.0}, "ror", "Central Europe")
    # Org 2 had none: filled, and the source string is kept verbatim
    assert got["Org 2"] == ({"lat": 51.5, "lon": -0.1}, "mapbox_temporary", "Western Europe")
    # Org 3: nothing anywhere
    assert got["Org 3"] == (None, None, None)
    assert stats["organization"] == {"rows": 3, "region": 2, "geolocation_overlay": 1}
    assert rows(out, "SELECT DISTINCT mergedIds = [hash('merged')] FROM organization") == [(True,)]  # passes through


def test_organization_with_list_geolocation_and_no_region_column(tmp_path, staging, enrich, oa_topics):
    """core_v3-style staging: geolocation DOUBLE[] = [lat, lon], no geolocation_source / region columns."""
    con = duckdb.connect(str(staging))
    con.execute("ALTER TABLE organization DROP COLUMN geolocation")
    con.execute("ALTER TABLE organization DROP COLUMN geolocation_source")
    con.execute("ALTER TABLE organization DROP COLUMN region")
    con.execute("ALTER TABLE organization ADD COLUMN geolocation DOUBLE[]")
    con.execute("UPDATE organization SET geolocation = [1.0, 2.0] WHERE legalName = 'Org 1'")
    con.close()
    out = tmp_path / "projects.duckdb"
    run("project", staging, enrich, oa_topics, out)
    got = {r[0]: r[1:] for r in rows(out, "SELECT legalName, geolocation, geolocation_source, region FROM organization")}
    assert got["Org 1"] == ([1.0, 2.0], None, "Central Europe")
    assert got["Org 2"] == ([51.5, -0.1], "mapbox_temporary", "Western Europe")


# ---- works ---------------------------------------------------------------------------------
def test_work_columns(tmp_path, staging, enrich, oa_topics):
    out = tmp_path / "works.duckdb"
    stats = run("work", staging, enrich, oa_topics, out)
    q = "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'work' ORDER BY ordinal_position"
    assert rows(out, q) == rows(staging, q) + [
        ("language_detected", "VARCHAR"), ("language_confidence", "FLOAT"), ("is_ch", "BOOLEAN"), ("pred", "FLOAT")
    ]
    got = {r[0]: r[1:] for r in rows(out, "SELECT openaireId, language_detected, language_confidence, is_ch, pred FROM work")}
    assert got == {
        "w1": ("eng_Latn", pytest.approx(0.9), None, None),  # English, but not classified
        "w2": ("eng_Latn", pytest.approx(0.8), True, pytest.approx(0.8)),
        "w3": ("deu_Latn", pytest.approx(0.7), None, None),
        "w4": (None, 0.0, None, None),
    }
    assert stats["work"] == {"rows": 4, "english": 2, "dch": 1, "dch_is_ch": 1}


def test_staging_columns_of_works_are_unchanged(tmp_path, staging, enrich, oa_topics):
    out = tmp_path / "works.duckdb"
    run("work", staging, enrich, oa_topics, out)
    added = "language_detected, language_confidence, is_ch, pred"
    assert rows(out, f"SELECT * EXCLUDE ({added}) FROM work ORDER BY id") == rows(staging, "SELECT * FROM work ORDER BY id")


def test_relations_of_works_without_a_project_are_kept(tmp_path, staging, enrich, oa_topics):
    con = duckdb.connect(str(staging))
    con.execute(
        "INSERT INTO relation VALUES (?, 'product', ?, 'organization', {'name': 'hasAuthorInstitution', 'type': 'x'}, NULL, NULL, NULL, NULL)",
        [work_id(3), org_id(2)],
    )
    con.close()
    out = tmp_path / "works.duckdb"
    run("work", staging, enrich, oa_topics, out)
    assert rows(out, "SELECT count(*) FROM relation") == [(4,)]
    assert rows(out, f"SELECT target FROM relation WHERE source = {work_id(3)}") == [(org_id(2),)]


def test_duplicate_side_output_rows_do_not_multiply_rows(tmp_path, staging, enrich, oa_topics):
    # a rerun that left a second part with the same keys (begin() only resets the marker, not the parts)
    side(enrich, "dch", "project", [{"id": project_id(1), "is_ch": True, "pred": 0.95}])
    side(enrich, "topics", "project", [{"id": project_id(1), "topic_id": 10001, "score": 0.9}] * 2)
    dst = tmp_path / "projects.duckdb"
    run("project", staging, enrich, oa_topics, dst)
    assert rows(dst, "SELECT count(*), count(DISTINCT id) FROM project") == [(4, 4)]
    # p1 has topics 10001 (three copies now) and 10002: one row each
    assert rows(dst, "SELECT topic_id FROM relation_topic WHERE source_id = %d ORDER BY 1" % project_id(1)) == [(10001,), (10002,)]


def test_duplicate_side_output_rows_do_not_multiply_works(tmp_path, staging, enrich, oa_topics):
    side(enrich, "language", "work", [{"id": work_id(1), "language": "eng_Latn", "confidence": 0.9}])
    side(enrich, "dch", "work", [{"id": work_id(2), "is_ch": True, "pred": 0.8}])
    side(enrich, "topics", "work", [{"id": work_id(1), "topic_id": 10001, "score": 0.7}])
    out = tmp_path / "works.duckdb"
    run("work", staging, enrich, oa_topics, out)
    assert rows(out, "SELECT count(*), count(DISTINCT id) FROM work") == [(4, 4)]
    assert rows(out, "SELECT count(*) FROM relation_topic") == [(1,)]


# ---- skip / _SUCCESS -----------------------------------------------------------------------
def test_missing_success_blocks_assembly_and_names_the_output(tmp_path, staging, enrich, oa_topics):
    (enrich / "dch" / "project" / "_SUCCESS").unlink()
    out = tmp_path / "projects.duckdb"
    with pytest.raises(AssembleError, match=r"dch/project"):
        run("project", staging, enrich, oa_topics, out)
    assert not out.exists()
    # the works file does not need the project outputs
    run("work", staging, enrich, oa_topics, tmp_path / "works.duckdb")


def test_nllb_seen_success_is_required_too(tmp_path, staging, enrich, oa_topics):
    (enrich / "nllb" / "seen" / "project" / "_SUCCESS").unlink()
    with pytest.raises(AssembleError, match=r"seen"):
        run("project", staging, enrich, oa_topics, tmp_path / "projects.duckdb")


def test_skip_keeps_schema_with_defaults_even_without_any_side_output(tmp_path, staging, enrich, oa_topics):
    full = tmp_path / "full.duckdb"
    run("project", staging, enrich, oa_topics, full)
    empty = tmp_path / "empty_enrich"  # nothing was ever run
    out = tmp_path / "skipped.duckdb"
    run("project", staging, empty, oa_topics, out, skip=sorted(asm.SKIPPABLE))

    q = "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = '%s' ORDER BY table_name, ordinal_position"
    for t in ("project", "organization", "relation_topic", "topic"):
        assert rows(out, q % t) == rows(full, q % t)
    assert rows(out, "SELECT count(*) FROM relation_topic") == [(0,)]
    assert rows(out, "SELECT count(*) FROM project WHERE is_translated OR is_ch IS NOT NULL OR pred IS NOT NULL OR len(minority_qid) > 0 OR pillars <> 0 OR theme IS NOT NULL") == [(0,)]
    orig = {r[0]: r[1:] for r in rows(staging, "SELECT openaireId, title, summary FROM project")}
    assert {r[0]: r[1:] for r in rows(out, "SELECT openaireId, title, summary FROM project")} == orig
    # region stays NULL, staging geolocation untouched, no overlay
    assert rows(out, "SELECT count(region), count(geolocation), count(geolocation_source) FROM organization") == [(0, 1, 1)]


def test_skip_ignores_existing_parts_and_only_blocks_missing_ones(tmp_path, staging, enrich, oa_topics):
    out = tmp_path / "projects.duckdb"
    (enrich / "nllb" / "project" / "_SUCCESS").unlink()
    run("project", staging, enrich, oa_topics, out, skip=["nllb"])
    # nllb parts exist on disk but were skipped: not applied
    assert rows(out, "SELECT count(*) FROM project WHERE is_translated") == [(0,)]
    assert rows(out, "SELECT title FROM project WHERE openaireId = 'p1'") == [("Digitale Kulturerbe Plattform",)]
    assert rows(out, "SELECT count(*) FROM project WHERE is_ch IS NOT NULL") == [(2,)]  # other outputs still applied


def test_unknown_skip_name(tmp_path, staging, enrich, oa_topics):
    with pytest.raises(AssembleError, match="unknown --skip"):
        run("project", staging, enrich, oa_topics, tmp_path / "x.duckdb", skip=["nope"])


def test_skip_every_enrichment_of_works(tmp_path, staging, enrich, oa_topics):
    """What core_v4_assemble_works_base builds."""
    full, out = tmp_path / "full.duckdb", tmp_path / "works_base.duckdb"
    run("work", staging, enrich, oa_topics, full)
    run("work", staging, tmp_path / "empty_enrich", oa_topics, out, skip=["language", "topics", "dch"])
    for table in ("work", "relation", "citation", "relation_topic"):
        assert rows(out, f"DESCRIBE {table}") == rows(full, f"DESCRIBE {table}")
    assert rows(out, "SELECT count(*), count(language_detected), count(language_confidence), count(is_ch), count(pred) FROM work") == [(4, 0, 0, 0, 0)]
    assert rows(out, "SELECT count(*) FROM relation_topic") == [(0,)]


# ---- --allow-unfinished --------------------------------------------------------------------
OTHER_STAGING = {"n": 1, "sum": "1", "xor": "1"}


@pytest.fixture
def unfinished(enrich, tmp_path):
    """dch of works with 3 files: shard 0 is finished, shard 1 was killed after its first part, shard 2 never ran."""
    shutil.rmtree(enrich / "dch" / "work")
    for i in range(3):
        side(enrich, "english_works", "work", [{"id": work_id(i + 1)}], shard=Shard(i, 3))
    side(enrich, "dch", "work", [{"id": work_id(1), "is_ch": True, "pred": 0.9}], shard=Shard(0, 3))
    side(enrich, "dch", "work", [{"id": work_id(2), "is_ch": False, "pred": 0.1}], shard=Shard(1, 3), complete=False)
    return enrich


def run_unfinished(staging, enrich, oa_topics, out, **kw):
    return run("work", staging, enrich, oa_topics, out, allow_unfinished=["dch"], **kw)


def test_unfinished_dch_blocks_without_the_option(tmp_path, staging, unfinished, oa_topics):
    with pytest.raises(AssembleError, match="_SUCCESS.*dch/work"):
        run("work", staging, unfinished, oa_topics, tmp_path / "works.duckdb")


def test_allow_unfinished_uses_the_parts_that_exist(tmp_path, staging, unfinished, oa_topics, caplog):
    out = tmp_path / "works.duckdb"
    with caplog.at_level("INFO"):
        stats = run_unfinished(staging, unfinished, oa_topics, out)
    assert dict(rows(out, "SELECT openaireId, is_ch FROM work")) == {"w1": True, "w2": False, "w3": None, "w4": None}
    assert "1 of 3 shards are finished, 1 more have some results" in caplog.text
    assert stats["work"]["dch"] == 2


def test_allow_unfinished_works_when_no_shard_is_finished(tmp_path, staging, unfinished, oa_topics):
    (unfinished / "dch" / "work" / "_SUCCESS.0-of-3").unlink()
    out = tmp_path / "works.duckdb"
    run_unfinished(staging, unfinished, oa_topics, out)
    assert rows(out, "SELECT count(pred) FROM work") == [(2,)]


def test_allow_unfinished_refuses_a_shard_of_another_staging(tmp_path, staging, unfinished, oa_topics):
    side(unfinished, "dch", "work", [], shard=Shard(2, 3), stamp=OTHER_STAGING)
    out = tmp_path / "works.duckdb"
    with pytest.raises(AssembleError, match="different staging.*dch/work.*computed against 1 ids, staging has 4 ids"):
        run_unfinished(staging, unfinished, oa_topics, out)
    assert not out.exists()


def test_allow_unfinished_refuses_english_works_of_another_staging(tmp_path, staging, unfinished, oa_topics):
    # The parts of the killed shard have no marker, so this is the only sign that they are stale.
    side(unfinished, "english_works", "work", [], stamp=OTHER_STAGING)
    with pytest.raises(AssembleError, match="different staging.*dch/work"):
        run_unfinished(staging, unfinished, oa_topics, tmp_path / "works.duckdb")


def test_allow_unfinished_refuses_when_there_is_nothing(tmp_path, staging, unfinished, oa_topics):
    shutil.rmtree(unfinished / "dch" / "work")
    with pytest.raises(AssembleError, match="no results at all"):
        run_unfinished(staging, unfinished, oa_topics, tmp_path / "works.duckdb")


def test_allow_unfinished_changes_nothing_when_dch_is_finished(tmp_path, staging, enrich, oa_topics, caplog):
    out = tmp_path / "works.duckdb"
    run_unfinished(staging, enrich, oa_topics, out)
    assert rows(out, "SELECT count(pred) FROM work") == [(1,)]
    assert "UNFINISHED" not in caplog.text


@pytest.mark.parametrize("entity, name", [("project", "dch"), ("work", "topics"), ("work", "nope")])
def test_allow_unfinished_is_only_for_dch_of_works(tmp_path, staging, enrich, oa_topics, entity, name):
    with pytest.raises(AssembleError, match="only possible for"):
        run(entity, staging, enrich, oa_topics, tmp_path / "x.duckdb", allow_unfinished=[name])


# ---- atomic output -------------------------------------------------------------------------
def test_failure_leaves_no_file_behind(tmp_path, staging, enrich):
    bad_topics = tmp_path / "bad_topics.duckdb"
    duckdb.connect(str(bad_topics)).close()  # exists but has no oa_topics_raw: fails after project/organization are built
    out = tmp_path / "gold" / "projects.duckdb"
    with pytest.raises(duckdb.Error):
        run("project", staging, enrich, bad_topics, out)
    assert not out.exists()
    assert sorted(p.name for p in out.parent.iterdir()) == []  # no .tmp, .wal or spill dir


def test_failure_keeps_the_previous_good_output(tmp_path, staging, enrich, oa_topics):
    out = tmp_path / "projects.duckdb"
    run("project", staging, enrich, oa_topics, out)
    before = rows(out, "SELECT count(*) FROM project")
    bad_topics = tmp_path / "bad_topics.duckdb"
    duckdb.connect(str(bad_topics)).close()
    with pytest.raises(duckdb.Error):
        run("project", staging, enrich, bad_topics, out)
    assert rows(out, "SELECT count(*) FROM project") == before
    assert sorted(p.name for p in tmp_path.iterdir() if p.name.startswith("projects")) == ["projects.duckdb"]


def test_rebuild_replaces_the_output_and_never_touches_staging(tmp_path, staging, enrich, oa_topics):
    out = tmp_path / "projects.duckdb"
    run("project", staging, enrich, oa_topics, out)
    stg_before = rows(staging, "SELECT count(*) FROM project")
    duckdb.connect(str(out)).execute("CREATE TABLE junk AS SELECT 1").close()
    run("project", staging, enrich, oa_topics, out)
    assert "junk" not in tables(out)
    assert rows(staging, "SELECT count(*) FROM project") == stg_before
    assert "is_translated" not in {r[0] for r in rows(staging, "SELECT column_name FROM information_schema.columns WHERE table_name = 'project'")}


# ---- cli -----------------------------------------------------------------------------------
def test_cli_with_explicit_paths(tmp_path, staging, unfinished, oa_topics):
    out = tmp_path / "cli_works.duckdb"
    asm.main([
        "--entity", "work", "--staging-db", str(staging), "--enrichment-dir", str(unfinished), "--out", str(out),
        "--skip", "nllb, topics", "--allow-unfinished", "dch", "--mem-mb", str(MEM), "--threads", "2",
    ])
    assert rows(out, "SELECT count(*), count(pred) FROM work") == [(4, 2)]
    assert rows(out, "SELECT count(*) FROM relation_topic") == [(0,)]


def test_cli_missing_success_exits_with_message(tmp_path, staging, oa_topics):
    with pytest.raises(SystemExit, match="_SUCCESS"):
        asm.main([
            "--entity", "project", "--staging-db", str(staging), "--enrichment-dir", str(tmp_path / "none"),
            "--out", str(tmp_path / "o.duckdb"), "--oa-topics-db", str(oa_topics), "--mem-mb", str(MEM),
        ])
    assert not (tmp_path / "o.duckdb").exists()


# ---- staging fingerprint -------------------------------------------------------------------
def rebuild_staging(staging):
    """A staging rebuild that dropped a project and a work (like a different --limit)."""
    con = duckdb.connect(str(staging))
    con.execute("DELETE FROM project WHERE openaireId = 'p3'")
    con.execute("DELETE FROM work WHERE openaireId = 'w4'")
    con.close()


def test_stale_side_outputs_block_assembly_with_a_clear_message(tmp_path, staging, enrich, oa_topics):
    rebuild_staging(staging)
    out = tmp_path / "projects.duckdb"
    with pytest.raises(AssembleError, match=r"different staging.*dch/project.*computed against 4 ids, staging has 3 ids"):
        run("project", staging, enrich, oa_topics, out)
    assert not out.exists()
    with pytest.raises(AssembleError, match="--allow-stale"):
        run("work", staging, enrich, oa_topics, tmp_path / "works.duckdb")


def test_allow_stale_lets_named_outputs_through(tmp_path, staging, enrich, oa_topics, caplog):
    rebuild_staging(staging)
    out = tmp_path / "projects.duckdb"
    every = sorted(asm.SKIPPABLE)
    with pytest.raises(AssembleError, match="different staging"):
        run("project", staging, enrich, oa_topics, out, allow_stale=[n for n in every if n != "dch"])  # one is still stale
    with caplog.at_level("WARNING"):
        run("project", staging, enrich, oa_topics, out, allow_stale=every)
    assert "STALE side output used" in caplog.text
    # orphan rows (side outputs of the vanished p3 / of project 99) are dropped by the join, the rest is applied
    assert rows(out, "SELECT count(*) FROM project") == [(3,)]
    assert rows(out, "SELECT title FROM project WHERE openaireId = 'p1'") == [("Digital Heritage Platform",)]
    with pytest.raises(AssembleError, match="unknown --skip / --allow-stale"):
        run("project", staging, enrich, oa_topics, out, allow_stale=["nope"])


def test_allow_stale_nllb_applies_cached_translations_only_to_ids_that_still_exist(tmp_path, staging, enrich, oa_topics):
    rebuild_staging(staging)  # p3 had a cached translation ("Title only"); it is gone from staging
    out = tmp_path / "projects.duckdb"
    others = [n for n in asm.SKIPPABLE if n != "nllb"]
    run("project", staging, enrich, oa_topics, out, skip=others, allow_stale=["nllb"])
    assert dict(rows(out, "SELECT openaireId, is_translated FROM project")) == {"p1": True, "p2": False, "p4": False}
    assert rows(out, "SELECT title FROM project WHERE openaireId = 'p1'") == [("Digital Heritage Platform",)]


def test_legacy_success_without_fingerprint_is_stale(tmp_path, staging, enrich, oa_topics):
    side(enrich, "dch", "project", [{"id": project_id(1), "is_ch": True, "pred": 0.9}], stamp=None)  # an older run: empty _SUCCESS
    with pytest.raises(AssembleError, match=r"dch/project: computed against no fingerprint recorded"):
        run("project", staging, enrich, oa_topics, tmp_path / "p.duckdb")
    run("project", staging, enrich, oa_topics, tmp_path / "p.duckdb", allow_stale=["dch"])
