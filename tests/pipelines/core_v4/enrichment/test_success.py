import duckdb
import pyarrow as pa
import pytest

from pipelines.core_v4.enrichment import success
from pipelines.core_v4.enrichment.fingerprint import staging_stamp
from tests.pipelines.core_v4.staging_fixture import make_staging_fixture, project_id
from pipelines.core_v4.enrichment.side_outputs import Shard, SideOutput


@pytest.fixture
def staging(tmp_path, monkeypatch):
    monkeypatch.setattr(success.time, "sleep", lambda seconds: None)
    return make_staging_fixture(tmp_path / "staging.duckdb")


def write_dch(enrichment_dir, entity, ids, shard=Shard()):
    out = SideOutput(enrichment_dir, "dch", entity, shard)
    out.begin()
    out.write(pa.table({"id": pa.array(ids, pa.uint64()), "is_dch": [True] * len(ids), "pred": [0.9] * len(ids)}))
    return out


def stamp(staging, entity):
    with duckdb.connect(str(staging), read_only=True) as con:
        return staging_stamp(con, entity)


def test_completed_shards_give_the_marker(staging, tmp_path, capsys):
    out = write_dch(tmp_path, "project", [project_id(1)], Shard(0, 2))
    write_dch(tmp_path, "project", [], Shard(1, 2))
    success.write_success(staging, tmp_path, "dch", "project", 2)
    assert out.success_path.exists()
    assert out.stamp() == stamp(staging, "project")
    assert not list(out.dir.glob("_SUCCESS.*"))
    warnings = capsys.readouterr().err
    assert "shard 1/2 wrote no rows" in warnings and "shard 0/2" not in warnings


def test_companion_output_is_marked_too(staging, tmp_path):
    outputs = [SideOutput(tmp_path, name, "project") for name in ("nllb", "nllb/seen")]
    row = {"id": pa.array([project_id(1)], pa.uint64()), "field": ["title"], "src_lang": ["deu_Latn"]}
    for out, extra in zip(outputs, ({"text_en": ["Digital heritage"]}, {"translated": [True]})):
        out.begin()
        out.write(pa.table({**row, **extra}))
    success.write_success(staging, tmp_path, "nllb", "project", 1)
    assert all(out.success_path.exists() for out in outputs)


def test_missing_directory_raises(staging, tmp_path):
    with pytest.raises(FileNotFoundError, match="wrote nothing"):
        success.write_success(staging, tmp_path, "dch", "project", 1)


def test_leftover_tmp_file_raises(staging, tmp_path):
    out = write_dch(tmp_path, "project", [project_id(1)])
    (out.dir / "part-000-000001.parquet.tmp").write_bytes(b"torn")
    with pytest.raises(RuntimeError, match="torn tmp files"):
        success.write_success(staging, tmp_path, "dch", "project", 1)
    assert not out.success_path.exists()
