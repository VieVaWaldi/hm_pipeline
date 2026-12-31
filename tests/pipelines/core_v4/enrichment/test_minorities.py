import duckdb
import pyarrow as pa
import pytest

from enrichment.minority_matching.matcher import Group, MinorityMatcher
from tests.pipelines.core_v4.staging_fixture import make_staging_fixture, project_id, work_id
from pipelines.core_v4.enrichment import minorities
from pipelines.core_v4.enrichment.minorities import run_entity
from pipelines.core_v4.enrichment.side_outputs import Shard, SideOutput

MATCHER = MinorityMatcher([Group("Q8060", ["Roma", "Romani"], "Romani people"), Group("Q99", ["urban planning"], "Planners")])


@pytest.fixture
def staging(tmp_path):
    return duckdb.connect(str(make_staging_fixture(tmp_path / "staging.duckdb")), read_only=True)


def run(staging, edir, entity, **kw):
    return run_entity(staging, entity, MATCHER, edir, allow_untranslated=True, workers=2, **kw)


def hits(edir, entity):
    return duckdb.sql(SideOutput(edir, "minorities", entity).read_all_sql()).fetchall()


def write_old_part(edir, shard=Shard()):
    old = pa.table({"id": pa.array([work_id(1)], pa.uint64()), "minority_qid": [["Q_OLD"]]})
    SideOutput(edir, "minorities", "work", shard).write(old)


def test_only_rows_with_a_match_are_written(staging, tmp_path):
    assert run(staging, tmp_path, "work") == 1
    assert hits(tmp_path, "work") == [(work_id(2), ["Q8060"])]
    assert SideOutput(tmp_path, "minorities", "work").is_complete()


def test_project_hit_in_the_summary(staging, tmp_path):
    run(staging, tmp_path, "project")
    assert hits(tmp_path, "project") == [(project_id(2), ["Q99"])]


def test_a_run_replaces_the_old_parts_of_its_shard(staging, tmp_path):
    write_old_part(tmp_path)
    write_old_part(tmp_path)
    run(staging, tmp_path, "work")
    assert hits(tmp_path, "work") == [(work_id(2), ["Q8060"])]


def test_a_run_keeps_the_parts_of_other_shards(staging, tmp_path):
    write_old_part(tmp_path, Shard(1, 2))
    run(staging, tmp_path, "work", shard=Shard(0, 2))
    assert (work_id(1), ["Q_OLD"]) in hits(tmp_path, "work")


def test_rerun_after_a_crash_gives_the_full_result(staging, tmp_path, monkeypatch):
    def crashing_batches(*args, **kw):
        yield pa.record_batch({"id": pa.array([work_id(2)], pa.uint64()), "full_text": ["Roma"]})
        raise RuntimeError("crash")

    run(staging, tmp_path, "work")
    with monkeypatch.context() as m:
        m.setattr(minorities, "text_batches", crashing_batches)
        with pytest.raises(RuntimeError, match="crash"):
            run(staging, tmp_path, "work")
    assert not SideOutput(tmp_path, "minorities", "work").is_complete()
    run(staging, tmp_path, "work")
    assert hits(tmp_path, "work") == [(work_id(2), ["Q8060"])]
    assert SideOutput(tmp_path, "minorities", "work").is_complete()


def test_more_batches_than_fit_in_the_queue(staging, tmp_path, monkeypatch):
    monkeypatch.setattr(minorities, "BATCH_ROWS", 1)
    assert minorities.run_entity(staging, "work", MATCHER, tmp_path, allow_untranslated=True, workers=1) == 1


def test_dry_run_writes_nothing(staging, tmp_path):
    assert run(staging, tmp_path, "work", test_rows=10, review=5) == 1
    assert not (tmp_path / "minorities").exists()


def test_shards_cover_everything_once(staging, tmp_path):
    assert sum(run(staging, tmp_path, "work", shard=Shard(i, 2)) for i in range(2)) == 1
    assert SideOutput(tmp_path, "minorities", "work").is_complete()
    assert hits(tmp_path, "work") == [(work_id(2), ["Q8060"])]


def test_review_sample(staging, tmp_path):
    run(staging, tmp_path, "work", review=5)
    header, *rows = (tmp_path / "minorities" / "work" / "review-0.csv").read_text().splitlines()
    assert header == "keyword,id,snippet,correct"
    assert len(rows) == 2 and "[[Romani]]" in rows[0] + rows[1] and "[[Roma]]" in rows[0] + rows[1]


def test_refuses_untranslated_unless_allowed(staging, tmp_path):
    from pipelines.core_v4.enrichment.text_sources import NllbNotReadyError

    with pytest.raises(NllbNotReadyError):
        run_entity(staging, "work", MATCHER, tmp_path, workers=2)
