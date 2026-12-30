"""
Shared "get text for entity rows" for every text-based core_v4 enrichment
(NLLB, topics, DCH, minorities, pillars). Replaces core_v3's text_sources.py:
no OFFSET paging, one streaming Arrow cursor, and the text is the English
translation where NLLB produced one.

    text_sql(entity, fields, with_nllb=True)   -> SQL string, columns (id, full_text)
    text_batches(con, entity, fields, ...)     -> iterator of pyarrow RecordBatches

Field vocabulary (also the `field` values in the nllb side output):
    project: title, summary, acronym, keywords, subjects
    work:    title, description (descriptions[1]), subjects, container (container.name)

NLLB gate: with_nllb=True left-joins nllb/<entity>, `COALESCE(text_en, original)` per field.
It refuses to run unless nllb/<entity> and nllb/seen/<entity> both carry a `_SUCCESS`
(a half-translated corpus silently mixes languages); pass allow_untranslated=True
(CLI: --allow-untranslated) to fall back to the original text with a warning.

Ordering is not guaranteed (no ORDER BY on 50M rows); resume with `exclude_ids_sql`
(SideOutput.done_ids_sql()) instead of offsets.
"""

import logging
import os
from pathlib import Path
from typing import Iterator, List, Literal, Optional, Sequence, Union
from uuid import uuid4

import duckdb
import pyarrow as pa

from pipelines.core_v4.enrichment.side_outputs import Shard, SideOutput

Entity = Literal["project", "work"]

DEFAULT_BATCH_SIZE = 10_000

# Templates over the table alias {a} (the alias is `e`; lambda params must not reuse it).
_FIELD_SQL = {
    "project": {
        "title": "{a}.title",
        "summary": "{a}.summary",
        "acronym": "{a}.acronym",
        "keywords": "{a}.keywords",
        "subjects": "list_aggregate({a}.subjects, 'string_agg', ' ')",
    },
    "work": {
        "title": "{a}.title",
        "description": "{a}.descriptions[1]",
        "subjects": "list_aggregate(list_filter(list_transform({a}.subjects, x -> x.subject.value), y -> y IS NOT NULL), 'string_agg', ' ')",
        "container": "{a}.container.name",
    },
}

# Rows without any usable text are not classified (same filters as core_v3).
_ROW_FILTER = {
    "project": "e.title IS NOT NULL OR e.summary IS NOT NULL",
    "work": "e.title IS NOT NULL OR len(e.descriptions) > 0",
}

# The fields NLLB translates by default.
NLLB_FIELDS = {"project": ["title", "summary"], "work": ["title", "description"]}


class NllbNotReadyError(RuntimeError):
    pass


def field_sql(entity: Entity, field: str, alias: str = "e") -> str:
    """SQL expression for one original text field of `entity`, on table alias `alias`."""
    try:
        template = _FIELD_SQL[entity][field]
    except KeyError:
        raise ValueError(f"unknown {entity} text field {field!r}; known: {sorted(_FIELD_SQL[entity])}") from None
    return template.format(a=alias)


def nllb_outputs(enrichment_dir: Union[str, Path], entity: Entity) -> List[SideOutput]:
    return [SideOutput(enrichment_dir, "nllb", entity), SideOutput(enrichment_dir, "nllb/seen", entity)]


def _use_nllb(enrichment_dir, entity: Entity, with_nllb: bool, allow_untranslated: bool) -> bool:
    if not with_nllb:
        return False
    missing = [o for o in nllb_outputs(enrichment_dir, entity) if not o.is_complete()]
    if not missing:
        return True
    if allow_untranslated:
        logging.warning(
            f"NLLB for {entity} is not complete ({', '.join(str(o.dir) for o in missing)} has no _SUCCESS): "
            "using the original, untranslated text (--allow-untranslated)"
        )
        return False
    raise NllbNotReadyError(
        f"NLLB translations for {entity} are not complete: no _SUCCESS in "
        f"{', '.join(str(o.dir) for o in missing)}. Run the nllb step first, "
        "or pass --allow-untranslated to use the original text."
    )


def _default_enrichment_dir() -> str:
    from common.config.pipelines import get_pipeline_paths

    return get_pipeline_paths()["core_v4"]["path_enrichment_dir"]


def text_sql(
    entity: Entity,
    fields: Sequence[str],
    with_nllb: bool = True,
    *,
    enrichment_dir: Optional[Union[str, Path]] = None,
    allow_untranslated: bool = False,
    shard: Shard = Shard(),
    exclude_ids_sql: Optional[str] = None,
    limit: Optional[int] = None,
) -> str:
    """SQL producing (id, full_text) for every row of `entity` that has text: the space-joined
    `fields`, each `COALESCE(nllb.text_en, original)` when with_nllb.

    shard              only ids with id % N = I
    exclude_ids_sql    a `SELECT id ...` of already-done ids (resume): anti-joined away
    limit              plain LIMIT (no offset, no order)
    """
    if not fields:
        raise ValueError("fields must not be empty")
    enrichment_dir = enrichment_dir if enrichment_dir is not None else _default_enrichment_dir()
    originals = {f: field_sql(entity, f) for f in fields}  # also validates the names
    translated = _use_nllb(enrichment_dir, entity, with_nllb, allow_untranslated)

    cte = ""
    join = ""
    if translated:
        nllb = SideOutput(enrichment_dir, "nllb", entity)
        aggs = ", ".join(f"max(text_en) FILTER (WHERE field = '{f}') AS t_{f}" for f in fields)
        field_list = ", ".join(f"'{f}'" for f in fields)
        # The join does not push the shard predicate down: without it here, every shard aggregates all translations.
        shard_filter = f" AND {shard.sql('id')}" if shard.sql("id") else ""
        cte = (
            f"WITH nllb AS (SELECT id, {aggs} FROM ({nllb.read_all_sql()}) "
            f"WHERE field IN ({field_list}){shard_filter} GROUP BY id) "
        )
        join = "LEFT JOIN nllb n ON n.id = e.id"
        parts = [f"COALESCE(n.t_{f}, {originals[f]})" for f in fields]
    else:
        parts = [originals[f] for f in fields]

    where = [f"({_ROW_FILTER[entity]})"]
    if shard.sql("e.id"):
        where.append(shard.sql("e.id"))
    if exclude_ids_sql:
        where.append(f"NOT EXISTS (SELECT 1 FROM ({exclude_ids_sql}) d WHERE d.id = e.id)")

    sql = (
        f"{cte}SELECT e.id, CONCAT_WS(' ', {', '.join(parts)}) AS full_text "
        f"FROM {entity} e {join} WHERE {' AND '.join(where)}"
    )
    if limit is not None:
        sql += f" LIMIT {int(limit)}"
    return sql


# DuckDB's memory_limit defaults to ~80% of the NODE's RAM and ignores the SLURM cgroup (a 64G job on a 257G node is
# OOM-killed), so open_staging caps itself: this share of the allocation, the rest is python, models, arrow batches.
DUCKDB_MEM_SHARE = 0.4
DUCKDB_MEM_MIN_MB = 2048


def job_memory_mb() -> Optional[int]:
    """Memory of this job in MB, None when unknown (local dev, tests). The Snakemake rules set JOB_MEM_MB, because
    Snakemake removes all SLURM_* variables from its jobs. SLURM_MEM_PER_NODE is only there in a manual sbatch."""
    mb = os.environ.get("JOB_MEM_MB") or os.environ.get("SLURM_MEM_PER_NODE")
    return int(mb) if mb else None


def duckdb_memory_limit() -> Optional[str]:
    """DuckDB `memory_limit` value (40% of the job's memory, at least 2 GB) or None if the allocation is unknown."""
    mb = job_memory_mb()
    if not mb:
        return None
    return f"{max(int(mb * DUCKDB_MEM_SHARE), DUCKDB_MEM_MIN_MB)}MB"


def limit_memory(con: duckdb.DuckDBPyConnection) -> None:
    """Caps DuckDB's memory to a share of the job's memory when known (see duckdb_memory_limit)."""
    limit = duckdb_memory_limit()
    if limit:
        con.execute(f"SET memory_limit = '{limit}'")
        logging.info(f"duckdb memory_limit = {limit}")
    else:
        logging.warning("duckdb memory_limit not set: the job's memory is unknown, duckdb may use 80% of the machine")


def use_own_temp_dir(con: duckdb.DuckDBPyConnection) -> None:
    """Gives this connection its own folder for the data that does not fit in memory. By default all jobs that open the
    same file share one folder with the same file names in it, so parallel jobs overwrite each other's data.
    DuckDB deletes the folder when the connection closes. A killed job leaves it behind."""
    (default,) = con.execute("SELECT current_setting('temp_directory')").fetchone()
    con.execute(f"SET temp_directory = '{default}-{uuid4().hex}'")


def open_staging(db_path: Optional[Union[str, Path]] = None) -> duckdb.DuckDBPyConnection:
    """Read-only connection to the core_v4 staging duckdb (enrichments never write to it), with limit_memory
    and use_own_temp_dir."""
    if db_path is None:
        from common.config.pipelines import get_pipeline_paths

        db_path = get_pipeline_paths()["core_v4"]["path_duck_staging"]
    con = duckdb.connect(str(db_path), read_only=True)
    limit_memory(con)
    use_own_temp_dir(con)
    return con


def text_batches(
    con: duckdb.DuckDBPyConnection,
    entity: Entity,
    fields: Sequence[str],
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
    with_nllb: bool = True,
    enrichment_dir: Optional[Union[str, Path]] = None,
    allow_untranslated: bool = False,
    shard: Shard = Shard(),
    exclude_ids_sql: Optional[str] = None,
    limit: Optional[int] = None,
) -> Iterator[pa.RecordBatch]:
    """Streams (id, full_text) as Arrow record batches over one cursor: no OFFSET, no fetchall().
    The connection stays usable meanwhile (a private cursor is used)."""
    sql = text_sql(
        entity,
        fields,
        with_nllb,
        enrichment_dir=enrichment_dir,
        allow_untranslated=allow_untranslated,
        shard=shard,
        exclude_ids_sql=exclude_ids_sql,
        limit=limit,
    )
    cursor = con.cursor()
    try:
        yield from cursor.execute(sql).to_arrow_reader(batch_size)
    finally:
        cursor.close()
