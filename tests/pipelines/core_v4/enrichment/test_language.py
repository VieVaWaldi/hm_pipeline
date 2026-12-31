from concurrent.futures import ThreadPoolExecutor

import duckdb
import pyarrow as pa
import pytest

from pipelines.core_v4.enrichment import language
from pipelines.core_v4.enrichment.side_outputs import Shard, SideOutput
from tests.pipelines.core_v4.staging_fixture import WORKS, make_staging_fixture, work_id

ALL_WORKS = sorted(work_id(i) for i, *_ in WORKS)


class FakeIdentifier:
    """Like the real one: nothing for short texts. German if the text has "Museen" in it, else English."""

    def __init__(self):
        self.texts = []

    def predict_batch(self, texts):
        self.texts += texts
        return [self._predict(text) for text in texts]

    def _predict(self, text):
        if len(text) < 20:
            return None, 0.0
        return ("deu_Latn", 0.9) if "Museen" in text else ("eng_Latn", 0.8)


@pytest.fixture
def staging(tmp_path):
    return make_staging_fixture(tmp_path / "staging.duckdb")


def run(staging, out, identifier=None, **kwargs):
    """Runs the step with a thread in place of the worker processes."""
    workers = ThreadPoolExecutor(1, initializer=language._init_worker, initargs=(identifier or FakeIdentifier(),))
    with workers as pool, duckdb.connect(str(staging), read_only=True) as con:
        return language.run(con, out, pool, max_in_flight=2, batch_rows=2, **kwargs)


def rows(out):
    return duckdb.sql(out.read_all_sql()).fetchall()


def test_every_work_gets_one_row(staging, tmp_path):
    out = SideOutput(tmp_path, "language", "work")
    counts = run(staging, out)
    assert {id_: (lang, round(conf, 2)) for id_, lang, conf in rows(out)} == {
        work_id(1): ("deu_Latn", 0.9),
        work_id(2): ("eng_Latn", 0.8),
        work_id(3): (None, 0.0),  # "Only a title" is too short
        work_id(4): (None, 0.0),  # no title and no description
    }
    assert len(rows(out)) == len(WORKS)
    assert counts == {"deu_Latn": 1, "eng_Latn": 1, None: 2}
    assert out.is_complete()


def test_uses_the_first_1000_characters_of_title_and_description(staging, tmp_path):
    with duckdb.connect(str(staging)) as con:
        con.execute("DELETE FROM work WHERE id <> hash('w1')")
        con.execute("UPDATE work SET title = 'Ein Titel', descriptions = [repeat('ä', 5000), 'second description']")
    identifier = FakeIdentifier()
    run(staging, SideOutput(tmp_path, "language", "work"), identifier)
    assert identifier.texts == ["Ein Titel " + "ä" * 990]


def test_resume_only_processes_missing_works(staging, tmp_path):
    out = SideOutput(tmp_path, "language", "work")
    out.write(pa.table({"id": pa.array([work_id(1)], pa.uint64()), "language": ["deu_Latn"], "confidence": [0.9]}))
    assert run(staging, out).total() == len(WORKS) - 1
    assert sorted(id_ for id_, *_ in rows(out)) == ALL_WORKS and out.is_complete()


def test_two_shards_cover_every_work_once(staging, tmp_path):
    for index in range(2):
        out = SideOutput(tmp_path, "language", "work", Shard(index, 2))
        assert not out.is_complete()
        run(staging, out)
    assert sorted(id_ for id_, *_ in rows(out)) == ALL_WORKS and out.is_complete()


def test_dry_run_writes_nothing(staging, tmp_path):
    out = SideOutput(tmp_path, "language", "work")
    assert run(staging, out, test_rows=2).total() == 2
    assert not out.dir.exists()


def test_with_worker_processes(staging, tmp_path):
    out = SideOutput(tmp_path, "language", "work")
    with language.start_workers(FakeIdentifier(), 2) as pool, duckdb.connect(str(staging), read_only=True) as con:
        language.run(con, out, pool, max_in_flight=4, batch_rows=1)
    assert sorted(id_ for id_, *_ in rows(out)) == ALL_WORKS
