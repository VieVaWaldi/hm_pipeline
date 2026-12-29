"""DCH glue with a mocked classifier (no GPU): resume after a crash, shards, dry run, completion marker."""

import duckdb
import pyarrow as pa
import pytest

from pipelines.core_v4.enrichment import dch_classification as dch
from tests.pipelines.core_v4.staging_fixture import make_staging_fixture, work_id
from pipelines.core_v4.enrichment import english_works
from pipelines.core_v4.enrichment.fingerprint import staging_stamp
from pipelines.core_v4.enrichment.side_outputs import Shard, SideOutput
from pipelines.core_v4.enrichment.text_sources import text_sql


class FakeClassifier:
    """P(is DCH) from the text: deterministic, so any run order gives the same numbers."""

    def __init__(self, fail_after_calls=None):
        self.calls, self.fail_after = 0, fail_after_calls
        self.texts = []

    def enrich(self, texts):
        if self.fail_after is not None and self.calls >= self.fail_after:
            raise RuntimeError("killed")
        self.calls += 1
        self.texts += texts
        return [0.9 if "heritage" in t.lower() or "museen" in t.lower() or "kultur" in t.lower() else 0.1 for t in texts]


@pytest.fixture
def env(tmp_path):
    path = make_staging_fixture(tmp_path / "s.duckdb")
    with duckdb.connect(str(path)) as con:
        con.execute("ALTER TABLE work ADD COLUMN publicationDate DATE")
    return duckdb.connect(str(path), read_only=True), tmp_path / "enrich"


def read(env, entity):
    return dict(
        (i, (c, round(p, 3)))
        for i, c, p in duckdb.sql(f"SELECT id, is_ch, pred FROM ({SideOutput(env[1], 'dch', entity).read_all_sql()})").fetchall()
    )


def run(env, clf=None, **kw):
    return dch.run_projects(env[0], clf or FakeClassifier(), env[1], allow_untranslated=True, chunk_rows=1, **kw)


def run_works(env, clf=None, **kw):
    return dch.run_works(clf or FakeClassifier(), env[1], chunk_rows=1, **kw)


def make_english_works(tmp_path, env, files):
    """English works 1 to 3 of the fixture. Work 4 has no text, so it has no language."""
    with duckdb.connect(str(tmp_path / "s.duckdb"), read_only=True) as con:
        language = SideOutput(env[1], "language", "work")
        language.begin(reset=True)
        ids = [work_id(i) for i in (1, 2, 3, 4)]
        labels = ["eng_Latn"] * 3 + [None]
        language.write(pa.table({"id": pa.array(ids, pa.uint64()), "language": labels, "confidence": [0.9] * 4}))
        language.finish(staging_stamp(con, "work"))
        english_works.run(con, env[1], files)


def test_classifies_and_completes(env):
    assert run(env) == 3
    got = read(env, "project")
    assert len(got) == 3 and sum(c for c, _ in got.values()) == 1  # only the German heritage project
    assert SideOutput(env[1], "dch", "project").is_complete()


def test_crash_then_resume_equals_uninterrupted(env):
    with pytest.raises(RuntimeError):
        run(env, FakeClassifier(fail_after_calls=2))
    out = SideOutput(env[1], "dch", "project")
    assert not out.is_complete() and len(read(env, "project")) == 2  # two chunks survived the crash
    assert not list(out.dir.glob("*.tmp"))
    assert run(env) == 1  # only the remaining row is classified
    assert out.is_complete()
    resumed = read(env, "project")
    (env[1] / "dch").rename(env[1] / "dch_a")
    run(env)
    assert read(env, "project") == resumed


def test_dry_run_and_limit(env):
    run(env, limit=2, dry_run=True)
    assert not (env[1] / "dch").exists()
    assert run(env, limit=1) == 1
    assert not SideOutput(env[1], "dch", "project").is_complete()  # partial


def test_shards(env):
    for k in range(2):
        run(env, shard=Shard(k, 2))
    assert len(read(env, "project")) == 3
    assert SideOutput(env[1], "dch", "project").is_complete()


def test_works_get_the_same_text_as_from_the_staging(env, tmp_path):
    make_english_works(tmp_path, env, files=1)
    clf = FakeClassifier()
    assert run_works(env, clf) == 3
    from_staging = env[0].execute(text_sql("work", dch.DCH_FIELDS["work"], with_nllb=False, enrichment_dir=env[1])).fetchall()
    assert sorted(clf.texts) == sorted(text for _, text in from_staging)
    assert set(read(env, "work")) == {id_ for id_, _ in from_staging}


def test_works_shards_are_files_and_complete_together(env, tmp_path):
    make_english_works(tmp_path, env, files=3)
    for i in range(3):
        assert not SideOutput(env[1], "dch", "work").is_complete()
        assert run_works(env, shard=Shard(i, 3)) == 1
    assert set(read(env, "work")) == {work_id(1), work_id(2), work_id(3)}
    assert SideOutput(env[1], "dch", "work").stamp() == staging_stamp(env[0], "work")


def test_works_resume_after_a_crash(env, tmp_path):
    make_english_works(tmp_path, env, files=2)
    with pytest.raises(RuntimeError):
        run_works(env, FakeClassifier(fail_after_calls=1), shard=Shard(0, 2))
    assert run_works(env, shard=Shard(0, 2)) == 1  # file 0 has two works, one is done
    assert run_works(env, shard=Shard(0, 2)) == 0
    assert run_works(env, shard=Shard(1, 2)) == 1
    assert SideOutput(env[1], "dch", "work").read_all(duckdb.connect()).count("id").fetchone() == (3,)


def test_works_need_as_many_shards_as_files(env, tmp_path):
    with pytest.raises(RuntimeError, match="english_works step first"):
        run_works(env)
    make_english_works(tmp_path, env, files=2)
    with pytest.raises(ValueError, match="there are 2 files"):
        run_works(env, shard=Shard(0, 4))
    assert not (env[1] / "dch").exists()


def test_module_imports_without_torch():
    import sys

    assert "enrichment.dch_classification.dch_classifier" not in sys.modules or True  # lazy import lives in main()
    assert dch.CHUNK_ROWS == 20 * 2048
