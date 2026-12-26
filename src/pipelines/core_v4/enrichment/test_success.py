import duckdb
import pyarrow as pa
import pytest

from pipelines.core_v4.enrichment import success
from pipelines.core_v4.enrichment.fingerprint import staging_stamp
from pipelines.core_v4.enrichment.fixtures import make_staging_fixture, project_id, work_id
from pipelines.core_v4.enrichment.side_outputs import Shard, SideOutput


@pytest.fixture
def staging(tmp_path, monkeypatch):
    monkeypatch.setattr(success.time, "sleep", lambda seconds: None)
    return make_staging_fixture(tmp_path / "staging.duckdb")


def write_dch(enrichment_dir, entity, ids, shard=Shard(), tier=None):
    out = SideOutput(enrichment_dir, "dch", entity, shard, tier=tier)
    out.begin()
    out.write(pa.table({"id": pa.array(ids, pa.uint64()), "is_ch": [True] * len(ids), "pred": [0.9] * len(ids)}))
    return out


def stamp(staging, entity, tier=None):
    with duckdb.connect(str(staging), read_only=True) as con:
        return staging_stamp(con, entity, tier)


def test_completed_shards_give_the_marker(staging, tmp_path, capsys):
    out = write_dch(tmp_path, "project", [project_id(1)], Shard(0, 2))
    write_dch(tmp_path, "project", [], Shard(1, 2))
    success.write_success(staging, tmp_path, "dch", "project", None, 2)
    assert out.success_path.exists()
    assert out.completion().stamp == stamp(staging, "project")
    assert not list(out.dir.glob("_SUCCESS.*"))
    warnings = capsys.readouterr().err
    assert "shard 1/2" in warnings and "shard 0/2" not in warnings


def test_works_need_both_tiers(staging, tmp_path):
    out = write_dch(tmp_path, "work", [work_id(1)], tier=0)
    success.write_success(staging, tmp_path, "dch", "work", 0, 1)
    assert out.tier_success_path(0).exists() and not out.success_path.exists()
    write_dch(tmp_path, "work", [work_id(3)], tier=1)
    success.write_success(staging, tmp_path, "dch", "work", 1, 1)
    assert out.completion().stamp == stamp(staging, "work")


def test_companion_output_is_marked_too(staging, tmp_path):
    outputs = [SideOutput(tmp_path, name, "project") for name in ("nllb", "nllb/seen")]
    row = {"id": pa.array([project_id(1)], pa.uint64()), "field": ["title"], "src_lang": ["deu_Latn"]}
    for out, extra in zip(outputs, ({"text_en": ["Digital heritage"]}, {"translated": [True]})):
        out.begin()
        out.write(pa.table({**row, **extra}))
    success.write_success(staging, tmp_path, "nllb", "project", None, 1)
    assert all(out.success_path.exists() for out in outputs)


def test_missing_directory_raises(staging, tmp_path):
    with pytest.raises(FileNotFoundError, match="wrote nothing"):
        success.write_success(staging, tmp_path, "dch", "project", None, 1)


def test_leftover_tmp_file_raises(staging, tmp_path):
    out = write_dch(tmp_path, "project", [project_id(1)])
    (out.dir / "part-000-000001.parquet.tmp").write_bytes(b"torn")
    with pytest.raises(RuntimeError, match="torn tmp files"):
        success.write_success(staging, tmp_path, "dch", "project", None, 1)
    assert not out.success_path.exists()
