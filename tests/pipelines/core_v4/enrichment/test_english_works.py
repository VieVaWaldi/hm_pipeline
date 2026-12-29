import duckdb
import pyarrow as pa
import pytest

from pipelines.core_v4.enrichment import english_works
from pipelines.core_v4.enrichment.fingerprint import staging_stamp
from pipelines.core_v4.enrichment.side_outputs import SideOutput
from tests.pipelines.core_v4.staging_fixture import make_staging_fixture

FILES = 3
DATES = {  # work i -> publicationDate, all English except work 7
    1: "2001-01-01", 2: None, 3: "2024-05-05", 4: "2010-01-01", 5: "2023-01-01", 6: "1990-01-01", 7: "2025-01-01",
}


def make_staging(path):
    make_staging_fixture(path)
    with duckdb.connect(str(path)) as con:
        con.execute("DELETE FROM work")
        con.execute("ALTER TABLE work ADD COLUMN publicationDate DATE")
        for i, date in DATES.items():
            con.execute(
                "INSERT INTO work (id, title, descriptions, subjects, container, publicationDate) VALUES (?, ?, ?, ?, ?, ?)",
                [i, f"Title {i}", ["x" * 6000], [{"subject": {"scheme": "s", "value": "Museum"}}], {"name": "Journal"}, date],
            )
    return path


def write_language(enrichment_dir, stamp):
    out = SideOutput(enrichment_dir, "language", "work")
    out.begin(reset=True)
    languages = ["deu_Latn" if i == 7 else "eng_Latn" for i in DATES]
    out.write(pa.table({"id": pa.array(DATES, pa.uint64()), "language": languages, "confidence": [0.9] * len(DATES)}))
    out.finish(stamp)


@pytest.fixture
def con(tmp_path):
    with duckdb.connect(str(make_staging(tmp_path / "staging.duckdb")), read_only=True) as con:
        write_language(tmp_path, staging_stamp(con, "work"))
        yield con


def ids_per_file(enrichment_dir):
    files = SideOutput(enrichment_dir, "english_works", "work").parts()
    return [{id_ for (id_,) in duckdb.sql(f"SELECT id FROM read_parquet('{file}')").fetchall()} for file in files]


def test_newest_first_undated_last_only_english(con, tmp_path):
    english_works.run(con, tmp_path, FILES)
    assert ids_per_file(tmp_path) == [{3, 5}, {4, 1}, {6, 2}]
    assert SideOutput(tmp_path, "english_works", "work").stamp() == staging_stamp(con, "work")


def test_texts_are_separate_columns_and_the_description_is_cut(con, tmp_path):
    english_works.run(con, tmp_path, FILES)
    works = SideOutput(tmp_path, "english_works", "work").read_all_sql()
    row = duckdb.sql(f"SELECT * FROM ({works}) WHERE id = 1")
    assert row.columns == english_works.SCHEMA.names
    assert row.fetchall() == [(1, "Title 1", "x" * 5000, "Museum", "Journal")]


def test_more_files_than_works(con, tmp_path):
    english_works.run(con, tmp_path, 8)
    assert [len(ids) for ids in ids_per_file(tmp_path)] == [1] * 6 + [0] * 2


def test_refuses_unfinished_or_outdated_language(con, tmp_path):
    marker = SideOutput(tmp_path, "language", "work").success_path
    marker.unlink()
    with pytest.raises(RuntimeError, match="Run the language step first"):
        english_works.run(con, tmp_path, FILES)
    write_language(tmp_path, {"n": 1, "sum": "1", "xor": "1"})
    with pytest.raises(RuntimeError, match="Run the language step first"):
        english_works.run(con, tmp_path, FILES)


def test_crash_leaves_no_usable_output_and_a_rerun_repairs_it(con, tmp_path, monkeypatch):
    def crash(*args):
        raise RuntimeError("killed")

    with monkeypatch.context() as patched:
        patched.setattr(english_works.pq, "write_table", crash)  # only called for the empty files, after the COPY
        with pytest.raises(RuntimeError, match="killed"):
            english_works.run(con, tmp_path, 8)
    assert not SideOutput(tmp_path, "english_works", "work").dir.exists()
    english_works.run(con, tmp_path, FILES)
    assert len(ids_per_file(tmp_path)) == FILES
    assert [path.name for path in (tmp_path / "english_works").iterdir()] == ["work"]


def test_dry_run_writes_nothing_and_a_limited_run_is_not_complete(con, tmp_path):
    english_works.run(con, tmp_path, FILES, limit=2, write=False)
    assert not (tmp_path / "english_works").exists()
    english_works.run(con, tmp_path, FILES, limit=2)
    assert not SideOutput(tmp_path, "english_works", "work").is_complete()
