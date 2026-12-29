"""
Language of every work, from its title and first description, written to
    <enrichment_dir>/language/work/part-<shard>-<n>.parquet     (id, language, confidence)

Works are not translated. Later steps only take the works tagged English (`eng_Latn`).
Every work gets a row, also without usable text (language NULL), so a missing id always means "not done yet".
OpenAIRE's own `language` column is ignored, it is often missing or wrong.

The language model has to be on disk (compute nodes have no internet):
    uv run python -m enrichment.nllb_translator.download --lid-only

Usage:
    uv run python -m pipelines.core_v4.enrichment.language --shard 0/4 --workers 32
    uv run python -m pipelines.core_v4.enrichment.language --test 1000      # dry run, no writes
"""

import argparse
import logging
import time
from collections import Counter
from concurrent.futures import Executor, ProcessPoolExecutor
from multiprocessing import get_context
from typing import Optional

import duckdb
import pyarrow as pa

from common.log.logger import setup_logging
from enrichment.nllb_translator.language_id import ENGLISH, LID_MAX_CHARS, LanguageIdentifier
from pipelines.core_v4.enrichment.cli import add_common_args, resolve
from pipelines.core_v4.enrichment.fingerprint import staging_stamp
from pipelines.core_v4.enrichment.side_outputs import SCHEMAS, SideOutput
from pipelines.core_v4.enrichment.text_sources import field_sql, open_staging

BATCH_ROWS = 50_000  # rows per worker task = per output part

_identifier = None


def _init_worker(identifier) -> None:
    global _identifier
    _identifier = identifier


def start_workers(identifier, workers: int) -> ProcessPoolExecutor:
    """Processes, because fastText holds the GIL. Forked, so they all share the parent's 1.2 GB model."""
    pool = ProcessPoolExecutor(workers, mp_context=get_context("fork"), initializer=_init_worker, initargs=(identifier,))
    pool.submit(int).result()  # the pool only forks at its first task: do it now, before duckdb starts threads
    return pool


def identify_batch(batch: pa.RecordBatch) -> pa.Table:
    languages, confidences = zip(*_identifier.predict_batch(batch["text"].to_pylist()))
    return pa.table({"id": batch["id"], "language": languages, "confidence": confidences}, schema=SCHEMAS["language"])


def works_sql(out: SideOutput, limit: Optional[int] = None) -> str:
    """(id, text) of this shard's works that have no row yet. Cuts the text here, so long abstracts stay in duckdb."""
    title, description = field_sql("work", "title"), field_sql("work", "description")
    sql = (
        f"SELECT e.id, left(concat_ws(' ', {title}, {description}), {LID_MAX_CHARS}) AS text FROM work e "
        f"WHERE NOT EXISTS (SELECT 1 FROM ({out.done_ids_sql()}) d WHERE d.id = e.id)"
    )
    if out.shard.sql("e.id"):
        sql += f" AND {out.shard.sql('e.id')}"
    return sql + (f" LIMIT {int(limit)}" if limit is not None else "")


def log_summary(counts: Counter) -> None:
    total = counts.total()
    logging.info(f"language: {total:,} works in this run, {counts[ENGLISH] / max(total, 1):.1%} English")
    logging.info(f"language: top 10 {counts.most_common(10)}")


def run(
    con: duckdb.DuckDBPyConnection,
    out: SideOutput,
    pool: Executor,
    *,
    max_in_flight: int,
    limit: Optional[int] = None,
    write: bool = True,
    batch_rows: int = BATCH_ROWS,
) -> Counter:
    """Tags this shard's remaining works. Returns the number of works per language."""
    stamp = staging_stamp(con, "work")
    if write:
        out.begin()
    counts, start = Counter(), time.time()
    batches = con.execute(works_sql(out, limit)).to_arrow_reader(batch_rows)
    # buffersize: without it, map would read all works into memory before the first result
    for table in pool.map(identify_batch, batches, buffersize=max_in_flight):
        if write:
            out.write(table)
        counts.update(table["language"].to_pylist())
        logging.info(f"language: {counts.total():,} works, {counts.total() / (time.time() - start):,.0f} rows/s")
    log_summary(counts)
    if write and limit is None:
        out.finish(stamp)
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_common_args(parser, text=False, entities=False)
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()
    setup_logging("core_v4-language", "run")
    res = resolve(args)
    out = SideOutput(res.enrichment_dir, "language", "work", res.shard)
    with start_workers(LanguageIdentifier(), args.workers) as pool, open_staging(res.db) as con:
        run(con, out, pool, max_in_flight=args.workers * 2, limit=res.limit, write=not res.dry_run)


if __name__ == "__main__":
    main()
