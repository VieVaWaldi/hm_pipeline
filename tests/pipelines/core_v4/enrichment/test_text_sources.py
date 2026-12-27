import logging

import duckdb
import pyarrow as pa
import pytest

from tests.pipelines.core_v4.staging_fixture import make_staging_fixture, project_id, work_id
from pipelines.core_v4.enrichment.side_outputs import Shard, SideOutput
from pipelines.core_v4.enrichment import text_sources
from pipelines.core_v4.enrichment.text_sources import NllbNotReadyError, field_sql, text_batches, text_sql


@pytest.fixture
def staging(tmp_path):
    return duckdb.connect(str(make_staging_fixture(tmp_path / "staging.duckdb")), read_only=True)


def write_nllb(edir, entity, rows, complete=True):
    """rows: (id, field, text_en, lang). Also writes nllb/seen."""
    nllb, seen = SideOutput(edir, "nllb", entity), SideOutput(edir, "nllb/seen", entity)
    for o in (nllb, seen):
        o.begin()
    nllb.write(pa.table({"id": pa.array([r[0] for r in rows], pa.uint64()), "field": [r[1] for r in rows],
                         "text_en": [r[2] for r in rows], "src_lang": [r[3] for r in rows]}))
    seen.write(pa.table({"id": pa.array([r[0] for r in rows], pa.uint64()), "field": [r[1] for r in rows],
                         "src_lang": [r[3] for r in rows], "translated": [True] * len(rows)}))
    if complete:
        nllb.finish()
        seen.finish()


def texts(con, sql):
    return dict(con.execute(sql).fetchall())


def test_project_text_without_nllb(staging, tmp_path):
    sql = text_sql("project", ["title", "summary", "acronym", "keywords", "subjects"], with_nllb=False, enrichment_dir=tmp_path)
    got = texts(staging, sql)
    assert len(got) == 3  # row 4 has neither title nor summary
    assert got[project_id(2)] == "Sustainable inclusive cities Resilient urban planning for everyone. SIC cities urban"
    assert got[project_id(3)] == "Titre seulement"  # NULL fields are skipped, not 'None'


def test_work_text_fields(staging, tmp_path):
    sql = text_sql("work", ["title", "description", "subjects", "container"], with_nllb=False, enrichment_dir=tmp_path)
    got = texts(staging, sql)
    assert len(got) == 3
    assert got[work_id(2)] == "Roma communities in Europe A study of Romani minorities. Roma Minority Studies"


def test_unknown_field_rejected(tmp_path):
    with pytest.raises(ValueError):
        text_sql("project", ["descriptions"], with_nllb=False, enrichment_dir=tmp_path)
    assert field_sql("work", "description", "w") == "w.descriptions[1]"


def test_nllb_coalesces_per_field(staging, tmp_path):
    write_nllb(tmp_path, "project", [(project_id(1), "title", "Digital Cultural Heritage Platform", "deu_Latn")])
    got = texts(staging, text_sql("project", ["title", "summary"], enrichment_dir=tmp_path))
    # title translated, summary (no translation row) keeps the original
    assert got[project_id(1)] == "Digital Cultural Heritage Platform Ein Projekt über digitale Archive."
    assert got[project_id(2)] == "Sustainable inclusive cities Resilient urban planning for everyone."


def test_shard_only_aggregates_its_own_translations(staging, tmp_path):
    write_nllb(tmp_path, "project", [(project_id(i), "title", f"English {i}", "deu_Latn") for i in (1, 2, 3)])
    whole = texts(staging, text_sql("project", ["title", "summary"], enrichment_dir=tmp_path))
    sharded = {}
    for shard in (Shard(0, 2), Shard(1, 2)):
        sql = text_sql("project", ["title", "summary"], enrichment_dir=tmp_path, shard=shard)
        assert shard.sql("id") in sql.split("GROUP BY id")[0]
        sharded |= texts(staging, sql)
    assert sharded == whole


def test_refuses_incomplete_nllb(staging, tmp_path):
    with pytest.raises(NllbNotReadyError, match="allow-untranslated"):
        text_sql("project", ["title"], enrichment_dir=tmp_path)  # nothing at all
    write_nllb(tmp_path, "project", [(project_id(1), "title", "X", "deu_Latn")], complete=False)
    with pytest.raises(NllbNotReadyError):
        text_sql("project", ["title"], enrichment_dir=tmp_path)


def test_requires_seen_too(tmp_path):
    write_nllb(tmp_path, "project", [(1, "title", "X", "deu_Latn")])
    (tmp_path / "nllb" / "seen" / "project" / "_SUCCESS").unlink()
    with pytest.raises(NllbNotReadyError):
        text_sql("project", ["title"], enrichment_dir=tmp_path)


def test_allow_untranslated_falls_back_with_warning(staging, tmp_path, caplog):
    with caplog.at_level(logging.WARNING):
        sql = text_sql("project", ["title"], enrichment_dir=tmp_path, allow_untranslated=True)
    assert "untranslated" in caplog.text
    assert texts(staging, sql)[project_id(1)] == "Digitale Kulturerbe Plattform"


def test_nllb_is_per_entity(staging, tmp_path):
    write_nllb(tmp_path, "project", [(project_id(1), "title", "X", "deu_Latn")])
    text_sql("project", ["title"], enrichment_dir=tmp_path)
    with pytest.raises(NllbNotReadyError):  # work has no NLLB output
        text_sql("work", ["title"], enrichment_dir=tmp_path)


def test_streaming_batches_resume_and_shard(staging, tmp_path):
    kwargs = dict(with_nllb=False, enrichment_dir=tmp_path)
    all_ids = {i for b in text_batches(staging, "project", ["title"], batch_size=1, **kwargs) for i in b.column("id").to_pylist()}
    assert all_ids == {project_id(i) for i in (1, 2, 3)}
    batches = list(text_batches(staging, "project", ["title"], batch_size=2, **kwargs))
    assert all(isinstance(b, pa.RecordBatch) for b in batches)

    done = SideOutput(tmp_path, "dch", "project")
    done.begin()
    done.write(pa.table({"id": pa.array([project_id(1)], pa.uint64()), "is_ch": [True], "pred": [0.9]}))
    rest = {i for b in text_batches(staging, "project", ["title"], exclude_ids_sql=done.done_ids_sql(), **kwargs) for i in b.column("id").to_pylist()}
    assert rest == {project_id(2), project_id(3)}

    shards = [
        {i for b in text_batches(staging, "project", ["title"], shard=Shard(k, 2), **kwargs) for i in b.column("id").to_pylist()}
        for k in range(2)
    ]
    assert shards[0] | shards[1] == all_ids and not shards[0] & shards[1]


def test_limit_and_read_only(staging, tmp_path):
    n = sum(b.num_rows for b in text_batches(staging, "work", ["title"], with_nllb=False, enrichment_dir=tmp_path, limit=2))
    assert n == 2
    with pytest.raises(duckdb.Error):
        staging.execute("DELETE FROM work")


_MEM_ENV = ("SLURM_MEM_PER_NODE", "SLURM_MEM_PER_CPU", "SLURM_CPUS_PER_TASK")


@pytest.fixture
def no_mem_info(monkeypatch, tmp_path):
    for k in _MEM_ENV:
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setattr(text_sources, "_CGROUP_MEM_FILES", (str(tmp_path / "nope"),))


def test_memory_limit_is_40_percent_of_slurm_mem(monkeypatch, no_mem_info):
    monkeypatch.setenv("SLURM_MEM_PER_NODE", "65536")  # --mem=64G
    assert text_sources.duckdb_memory_limit() == "26214MB"


def test_memory_limit_from_per_cpu(monkeypatch, no_mem_info):
    monkeypatch.setenv("SLURM_MEM_PER_CPU", "4000")
    monkeypatch.setenv("SLURM_CPUS_PER_TASK", "8")
    assert text_sources.duckdb_memory_limit() == "12800MB"


def test_memory_limit_floor(monkeypatch, no_mem_info):
    monkeypatch.setenv("SLURM_MEM_PER_NODE", "1000")
    assert text_sources.duckdb_memory_limit() == "2048MB"


def test_memory_limit_from_cgroup(monkeypatch, no_mem_info, tmp_path):
    f = tmp_path / "memory.max"
    f.write_text(f"{64 * 2**30}\n")
    monkeypatch.setattr(text_sources, "_CGROUP_MEM_FILES", (str(f),))
    assert text_sources.duckdb_memory_limit() == "26214MB"
    f.write_text("max\n")
    assert text_sources.duckdb_memory_limit() is None


def test_open_staging_sets_memory_limit_only_when_known(monkeypatch, no_mem_info, tmp_path):
    db = make_staging_fixture(tmp_path / "staging.duckdb")
    con = text_sources.open_staging(db)
    default = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
    con.close()
    assert text_sources.duckdb_memory_limit() is None

    monkeypatch.setenv("SLURM_MEM_PER_NODE", "10000")  # -> 4000 MB
    con = text_sources.open_staging(db)
    limit = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
    con.close()
    assert limit != default and limit.startswith(("3.7", "3.9", "4.0")), limit
