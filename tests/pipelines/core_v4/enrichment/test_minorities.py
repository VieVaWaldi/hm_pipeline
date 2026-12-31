import duckdb
import pyarrow as pa
import pytest

from enrichment.minority_matching.matcher import Group, MinorityMatcher
from tests.pipelines.core_v4.staging_fixture import make_english_works, make_staging_fixture, project_id, work_id
from pipelines.core_v4.enrichment import minorities
from pipelines.core_v4.enrichment.fingerprint import staging_stamp
from pipelines.core_v4.enrichment.side_outputs import Shard, SideOutput

MATCHER = MinorityMatcher([Group("Q8060", ["Roma", "Romani"], "Romani people"), Group("Q99", ["urban planning"], "Planners")])


@pytest.fixture
def env(tmp_path):
    con = duckdb.connect(str(make_staging_fixture(tmp_path / "staging.duckdb")), read_only=True)
    return con, tmp_path / "enrich"


def run_projects(env, **kw):
    con, edir = env
    return minorities.run_projects(con, MATCHER, edir, **{"allow_untranslated": True, "workers": 2, **kw})


def run_works(env, **kw):
    return minorities.run_works(MATCHER, env[1], workers=2, **kw)


def output(env, entity):
    return SideOutput(env[1], "minorities", entity)


def hits(env, entity):
    return duckdb.sql(output(env, entity).read_all_sql()).fetchall()


def write_part(env, entity, id_, shard=Shard()):
    old = pa.table({"id": pa.array([id_], pa.uint64()), "minority_qid": [["Q_OLD"]]})
    SideOutput(env[1], "minorities", entity, shard).write(old)


def crashing_batches(*args, **kw):
    yield pa.record_batch({"id": pa.array([project_id(2)], pa.uint64()), "full_text": ["urban planning"]})
    raise RuntimeError("crash")


def test_only_projects_with_a_match_are_written(env):
    assert run_projects(env) == 1
    assert hits(env, "project") == [(project_id(2), ["Q99"])]
    assert output(env, "project").stamp() == staging_stamp(env[0], "project")


def test_a_run_replaces_all_old_parts_of_its_shard_only(env):
    for _ in range(2):
        write_part(env, "project", project_id(1), Shard(0, 2))
    write_part(env, "project", project_id(3), Shard(1, 2))
    run_projects(env, shard=Shard(0, 2))
    assert [id_ for id_, qids in hits(env, "project") if qids == ["Q_OLD"]] == [project_id(3)]


def test_rerun_after_a_crash_gives_the_full_result(env, monkeypatch):
    run_projects(env)
    with monkeypatch.context() as m:
        m.setattr(minorities, "text_batches", crashing_batches)
        with pytest.raises(RuntimeError, match="crash"):
            run_projects(env)
    assert not output(env, "project").is_complete()
    run_projects(env)
    assert hits(env, "project") == [(project_id(2), ["Q99"])]
    assert output(env, "project").is_complete()


def test_project_shards_complete_together(env):
    assert run_projects(env, shard=Shard(0, 2)) + run_projects(env, shard=Shard(1, 2)) == 1
    assert output(env, "project").is_complete()


def test_more_batches_than_the_queue_holds(env, monkeypatch):
    monkeypatch.setattr(minorities, "BATCH_ROWS", 1)
    assert run_projects(env, workers=1) == 1


def test_refuses_untranslated_projects_unless_allowed(env):
    from pipelines.core_v4.enrichment.text_sources import NllbNotReadyError

    with pytest.raises(NllbNotReadyError):
        run_projects(env, allow_untranslated=False)


def test_works_shards_are_files_and_complete_together(env):
    make_english_works(*env, files=3)
    assert sum(run_works(env, shard=Shard(i, 3)) for i in range(3)) == 1
    assert hits(env, "work") == [(work_id(2), ["Q8060"])]
    assert output(env, "work").stamp() == staging_stamp(env[0], "work")


def test_works_do_not_skip_ids_that_the_output_already_has(env):
    make_english_works(*env, files=2)
    write_part(env, "work", work_id(2), Shard(1, 2))
    assert sum(run_works(env, shard=Shard(i, 2)) for i in range(2)) == 1
    assert hits(env, "work") == [(work_id(2), ["Q8060"])]


def test_dry_run_writes_nothing(env):
    make_english_works(*env, files=1)
    assert run_projects(env, test_rows=10, review=5) == 1
    assert run_works(env, test_rows=10, review=5) == 1
    assert not (env[1] / "minorities").exists()


def test_review_sample(env):
    make_english_works(*env, files=1)
    run_works(env, review=5)
    header, *rows = (env[1] / "minorities" / "work" / "review-0.csv").read_text().splitlines()
    assert header == "keyword,id,snippet,correct"
    assert len(rows) == 2 and "[[Romani]]" in rows[0] + rows[1] and "[[Roma]]" in rows[0] + rows[1]
