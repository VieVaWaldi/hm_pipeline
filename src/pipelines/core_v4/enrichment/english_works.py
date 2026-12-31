"""
The texts of all English works in numbered files, newest works first:
    <enrichment_dir>/english_works/work/part-<file>-000000.parquet     (id, title, description, subjects, container)

The dch, topics and minorities jobs read one small file each instead of all scanning the 400 GB staging. File 0 holds the newest works, so the most
useful results come first. Works without a date come last. The order inside a file is random.

Usage:
    uv run python -m pipelines.core_v4.enrichment.english_works --files 60 --mem-mb 200000 --threads 32
    uv run python -m pipelines.core_v4.enrichment.english_works --test 1000      # dry run, no writes
"""

import argparse
import logging
import shutil
from pathlib import Path
from typing import Iterator, Optional, Sequence, Tuple

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from common.database.duck.resources import add_resource_args, apply_duckdb_limits
from common.log.logger import setup_logging
from enrichment.nllb_translator.language_id import ENGLISH
from pipelines.core_v4.enrichment.cli import add_common_args, resolve
from pipelines.core_v4.enrichment.fingerprint import Stamp, describe, same, staging_stamp
from pipelines.core_v4.enrichment.side_outputs import SCHEMAS, SideOutput
from pipelines.core_v4.enrichment.text_sources import field_sql, limit_memory, open_staging, use_own_temp_dir

SCHEMA = SCHEMAS["english_works"]
MAX_DESCRIPTION_CHARS = 5_000  # BERT reads at most 512 tokens


# ---- writing -------------------------------------------------------------------------------
def language_of(con: duckdb.DuckDBPyConnection, enrichment_dir) -> Tuple[SideOutput, Stamp]:
    """The language output and the staging stamp. Refuses a language output that is unfinished or from another staging."""
    language, stamp = SideOutput(enrichment_dir, "language", "work"), staging_stamp(con, "work")
    if not same(language.stamp(), stamp):
        raise RuntimeError(
            f"{language.dir} is not finished for this staging (staging: {describe(stamp)}, "
            f"language: {describe(language.stamp())}). Run the language step first."
        )
    return language, stamp


def assign_files(con: duckdb.DuckDBPyConnection, language: SideOutput, files: int, limit: Optional[int] = None) -> None:
    """Temp table work_file (id, publicationDate, file). Sorts only ids and dates, the texts would be over 150 GB."""
    limit_sql = f"LIMIT {int(limit)}" if limit is not None else ""
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE work_file AS
        SELECT id, publicationDate, ntile({int(files)}) OVER (ORDER BY publicationDate DESC NULLS LAST, id) - 1 AS file
        FROM (
            SELECT w.id, w.publicationDate FROM work w
            JOIN ({language.read_all_sql()}) l ON l.id = w.id
            WHERE l.language = '{ENGLISH}' {limit_sql}
        )
        """
    )
    total, newest, oldest = con.execute(
        "SELECT count(*), max(publicationDate) FILTER (file = 0), min(publicationDate) FILTER (file = 0) FROM work_file"
    ).fetchone()
    logging.info(f"english_works: {total:,} works in {files} files, file 0 from {oldest} to {newest}")


def write_files(con: duckdb.DuckDBPyConnection, folder: Path, files: int) -> None:
    columns = {name: field_sql("work", name) for name in SCHEMA.names if name != "id"}
    columns["description"] = f"left({columns['description']}, {MAX_DESCRIPTION_CHARS})"
    select = ", ".join(f"{sql} AS {name}" for name, sql in columns.items())
    con.execute("SET preserve_insertion_order=false")
    con.execute(f"SET partitioned_write_max_open_files={max(files, 100)}")  # else duckdb splits a file into several
    con.execute(
        f"COPY (SELECT f.file, e.id, {select} FROM work e JOIN work_file f ON f.id = e.id) "
        f"TO '{folder}' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (file))"
    )
    for i in range(files):
        target, partition = folder / f"part-{i:03d}-000000.parquet", folder / f"file={i}"
        if partition.is_dir():
            (written,) = partition.iterdir()
            written.rename(target)
            partition.rmdir()
        else:  # fewer works than files: readers still expect every file
            pq.write_table(SCHEMA.empty_table(), target)


def run(
    con: duckdb.DuckDBPyConnection, enrichment_dir, files: int, *, test_rows: Optional[int] = None
) -> None:
    language, stamp = language_of(con, enrichment_dir)
    assign_files(con, language, files, limit=test_rows)
    if test_rows is not None:
        return
    out = SideOutput(enrichment_dir, "english_works", "work")
    unfinished = out.dir.with_name("work.unfinished")  # moved into place at the end, so a crash leaves nothing usable
    shutil.rmtree(unfinished, ignore_errors=True)
    unfinished.mkdir(parents=True)
    write_files(con, unfinished, files)
    shutil.rmtree(out.dir, ignore_errors=True)
    unfinished.rename(out.dir)
    out.finish(stamp)


# ---- reading -------------------------------------------------------------------------------
def english_batches(
    enrichment_dir, out: SideOutput, fields: Sequence[str], *, batch_size: int, test_rows: Optional[int], resume: bool = True
) -> Tuple[Iterator[pa.RecordBatch], Stamp]:
    """The works of file I for shard I/N of `out`, as batches of (id, full_text), and the stamp of the staging they came from.
    The text is the same that text_sources.text_batches builds. With `resume`, works that `out` already has are skipped, except in a dry run."""
    works = SideOutput(enrichment_dir, "english_works", "work")
    stamp, files = works.stamp(), works.parts()
    if stamp is None:
        raise RuntimeError(f"{works.dir} is not complete. Run the english_works step first.")
    if out.shard.count != len(files):
        raise ValueError(f"--shard {out.shard}: there are {len(files)} files of English works, so use I/{len(files)}")
    sql = f"SELECT e.id, concat_ws(' ', {', '.join(fields)}) AS full_text FROM read_parquet('{files[out.shard.index]}') e"
    if test_rows is not None:
        sql += f" LIMIT {int(test_rows)}"
    elif resume:
        # Unsharded: with a shard, done_ids_sql only returns ids with id % N == I, but here a shard is a file.
        done_ids_sql = SideOutput(enrichment_dir, out.name, "work").done_ids_sql()
        sql += f" WHERE NOT EXISTS (SELECT 1 FROM ({done_ids_sql}) d WHERE d.id = e.id)"
    return _stream(sql, batch_size), stamp


def _stream(sql: str, batch_size: int) -> Iterator[pa.RecordBatch]:
    with duckdb.connect() as con:
        limit_memory(con)
        use_own_temp_dir(con)
        yield from con.execute(sql).to_arrow_reader(batch_size)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_common_args(parser, text=False, entities=False)
    add_resource_args(parser, default_threads=32)
    parser.add_argument("--files", type=int, default=60, help="number of files, one per dch, topics or minorities job")
    args = parser.parse_args()
    setup_logging("core_v4-english_works", "run")
    res = resolve(args)
    if res.shard.count != 1:
        raise SystemExit("english_works sorts all works by date: run it unsharded")
    with open_staging(res.db) as con:
        apply_duckdb_limits(con, args.mem_mb, args.threads)
        run(con, res.enrichment_dir, args.files, test_rows=res.test_rows)


if __name__ == "__main__":
    main()
