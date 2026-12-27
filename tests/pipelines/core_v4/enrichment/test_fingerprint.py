import duckdb
import pytest

from pipelines.core_v4.enrichment.fingerprint import describe, same, staging_stamp
from tests.pipelines.core_v4.staging_fixture import make_staging_fixture


@pytest.fixture
def con(tmp_path):
    return duckdb.connect(str(make_staging_fixture(tmp_path / "staging.duckdb")))


def test_stamp_changes_with_the_id_set(con):
    before = staging_stamp(con, "work")
    assert before["n"] == 4
    assert staging_stamp(con, "work") == before  # deterministic
    con.execute("DELETE FROM work WHERE openaireId = 'w4'")
    after = staging_stamp(con, "work")
    assert after["n"] == 3 and not same(before, after)
    con.execute("UPDATE work SET title = 'changed'")  # texts are not covered, only ids
    assert staging_stamp(con, "work") == after


def test_same_count_different_ids_differ(con):
    before = staging_stamp(con, "project")
    con.execute("UPDATE project SET id = id + 1 WHERE openaireId = 'p1'")
    after = staging_stamp(con, "project")
    assert after["n"] == before["n"] and not same(before, after)


def test_attached_catalog(con, tmp_path):
    direct = staging_stamp(con, "work")
    con.close()
    other = duckdb.connect()
    other.execute(f"ATTACH '{tmp_path / 'staging.duckdb'}' AS stg (READ_ONLY)")
    assert staging_stamp(other, "work", "stg") == direct


def test_same_and_describe():
    assert not same(None, None) and not same({"n": 1, "sum": "1", "xor": "1"}, None)
    assert same({"n": 1, "sum": "5", "xor": "1"}, {"n": 1, "sum": 5, "xor": "1"})
    assert describe(None) == "no fingerprint recorded" and describe({"n": 1234, "sum": "0", "xor": "0"}) == "1,234 ids"
