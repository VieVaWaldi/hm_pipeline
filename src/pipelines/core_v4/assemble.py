"""
Builds the final core_v4 duckdb files, projects or works, from the staging duckdb and the parquet outputs of the enrichments.
Tables, columns and options: READ_ASSEMBLE.md

Usage:
    uv run python -m pipelines.core_v4.assemble --entity project
    uv run python -m pipelines.core_v4.assemble --entity work --mem-mb 200000 --threads 32
    uv run python -m pipelines.core_v4.assemble --entity work --allow-unfinished dch
"""

import argparse
import logging
import os
import shutil
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, Optional, Sequence, Union

import duckdb
import psutil

from common.config.dumps import get_dumps_paths
from common.config.pipelines import get_pipeline_paths
from common.database.duck.resources import DUCKDB_MEM_HEADROOM_MB, add_resource_args
from common.database.duck.utils import fetch_value, sql_str
from common.log.logger import setup_logging
from enrichment.nllb_translator.language_id import ENGLISH
from enrichment.topic_modelling.schema import CREATE_TOPIC_SQL
from pipelines.core_v4.enrichment import fingerprint
from pipelines.core_v4.enrichment.cli import resolve
from pipelines.core_v4.enrichment.side_outputs import SideOutput

# The side outputs that go into each file.
FILE_ENRICHMENTS = {
    "project": [
        *((name, "project") for name in ["nllb", "topics", "theme", "dch", "minorities", "pillars"]),
        ("geolocation", "organization"),
        ("regions", "organization"),
    ],
    "work": [(name, "work") for name in ["language", "topics", "dch"]],
}
SKIPPABLE = list(dict.fromkeys(name for enrichments in FILE_ENRICHMENTS.values() for name, _ in enrichments))
CAN_BE_UNFINISHED = ["dch"]  # of works only, their classifier needs more GPU time than we may get

_WORK_TYPES = "('product', 'work')"

Stats = Dict[str, Dict[str, int]]  # table -> what was counted -> rows


class AssembleError(RuntimeError):
    pass


# ---- side outputs --------------------------------------------------------------------------
def _needed_outputs(entity: str, skip: Iterable[str]):
    """(enrichment name, side output name, the entity dir it lives in) for every side output the file reads."""
    for name, out_entity in FILE_ENRICHMENTS[entity]:
        if name in skip:
            continue
        for n in [name, "nllb/seen"] if name == "nllb" else [name]:  # nllb/seen gates NLLB completeness too
            yield name, n, out_entity


def check_complete(enrichment_dir, entity: str, skip: Iterable[str] = (), allow_unfinished: Iterable[str] = ()) -> None:
    """Raises AssembleError listing every side output this file needs that has no `_SUCCESS`. Those in `allow_unfinished`
    only need some results."""
    missing = []
    for name, n, out_entity in _needed_outputs(entity, skip):
        out = SideOutput(enrichment_dir, n, out_entity)
        if out.is_complete():
            continue
        if name not in allow_unfinished:
            missing.append(str(out.dir))
        elif not out.parts():
            raise AssembleError(f"--allow-unfinished {name}: there are no results at all in {out.dir}. Use --skip {name} to build without them")
    if missing:
        raise AssembleError(
            "side outputs without _SUCCESS block assembly (finish them, or pass --skip <name> to build without them): "
            + ", ".join(missing)
        )


def _recorded_stamps(enrichment_dir, out: SideOutput) -> List[Optional[fingerprint.Stamp]]:
    """The stagings that `out` was computed against, according to its markers."""
    if out.is_complete():
        return [out.stamp()]
    # A shard that is not finished has no marker. But every shard reads its works from english_works, which has one.
    english_works = SideOutput(enrichment_dir, "english_works", "work")
    return [english_works.stamp(), *out.finished_shards().values()]


def log_unfinished(enrichment_dir, entity: str, allow_unfinished: Iterable[str]) -> None:
    for name in allow_unfinished:
        out = SideOutput(enrichment_dir, name, entity)
        if out.is_complete():
            continue
        shards = len(SideOutput(enrichment_dir, "english_works", "work").parts())  # one shard per file
        finished = {shard.index for shard in out.finished_shards()}
        partial = out.shards_with_parts() - finished
        logging.warning(
            f"UNFINISHED side output used because of --allow-unfinished {name}: {len(finished)} of {shards} shards are finished, "
            f"{len(partial)} more have some results. All other works stay NULL"
        )


def check_current(
    con: duckdb.DuckDBPyConnection,
    enrichment_dir,
    entity: str,
    skip: Iterable[str] = (),
    allow_stale: Iterable[str] = (),
    catalog: str = "stg",
) -> List[str]:
    """Raises AssembleError for every needed side output whose fingerprint is not the current staging's
    (a stale output, e.g. computed before a staging rebuild), except those named in `allow_stale`. Returns the
    names that were let through although stale. Call after check_complete."""
    allow_stale = set(allow_stale)
    expected: Dict[str, dict] = {}
    stale, allowed = [], []
    for name, n, out_entity in _needed_outputs(entity, skip):
        out = SideOutput(enrichment_dir, n, out_entity)
        if out_entity not in expected:
            expected[out_entity] = fingerprint.staging_stamp(con, out_entity, catalog=catalog)
        different = [s for s in _recorded_stamps(enrichment_dir, out) if not fingerprint.same(s, expected[out_entity])]
        if not different:
            continue
        detail = f"{out.dir}: computed against {fingerprint.describe(different[0])}, staging has {fingerprint.describe(expected[out_entity])}"
        if name in allow_stale:
            allowed.append(name)
            logging.warning(f"STALE side output used because of --allow-stale {name}: {detail}")
        else:
            stale.append(detail)
    if stale:
        raise AssembleError(
            "side outputs computed against a different staging (the staging was rebuilt after they ran): "
            + "; ".join(stale)
            + ". Rerun those enrichments, or pass --allow-stale <name> to use them anyway (rows are matched by id: ids that are no "
            "longer in staging are ignored, new ids get no result; for nllb that reuses the cached translations, "
            "which are wrong for a row whose text changed under the same id)."
        )
    return sorted(set(allowed))


class _Sides:
    """SQL for each side output: the real parts, or an empty relation with the schema when skipped."""

    def __init__(self, enrichment_dir, entity: str, skip: Iterable[str]):
        self.enrichment_dir, self.entity, self.skip = enrichment_dir, entity, set(skip)

    def sql(self, name: str, entity: Optional[str] = None) -> str:
        out = SideOutput(self.enrichment_dir, name, entity or self.entity)
        return out._empty_sql() if name in self.skip else out.read_all_sql()


def _one_per_id(sides: _Sides, name: str) -> str:
    """A rerun can leave the same id in two parts, which must not multiply rows."""
    return f"(SELECT DISTINCT ON (id) * FROM ({sides.sql(name)}))"


# ---- project -------------------------------------------------------------------------------
def build_project(con: duckdb.DuckDBPyConnection, sides: _Sides) -> None:
    con.execute(
        f"""
        CREATE TABLE project AS
        SELECT
            e.* REPLACE (COALESCE(n.title, e.title) AS title, COALESCE(n.summary, e.summary) AS summary),
            n.id IS NOT NULL AS is_translated,
            d.is_ch,
            d.pred,
            COALESCE(m.minority_qid, []) AS minority_qid,
            COALESCE(p.pillars, 0)::UTINYINT AS pillars,
            t.theme
        FROM stg.project e
        LEFT JOIN (
            SELECT id, max(text_en) FILTER (field = 'title') AS title, max(text_en) FILTER (field = 'summary') AS summary
            FROM ({sides.sql('nllb')}) GROUP BY id
        ) n ON n.id = e.id
        LEFT JOIN {_one_per_id(sides, 'dch')} d ON d.id = e.id
        LEFT JOIN {_one_per_id(sides, 'minorities')} m ON m.id = e.id
        LEFT JOIN {_one_per_id(sides, 'pillars')} p ON p.id = e.id
        LEFT JOIN {_one_per_id(sides, 'theme')} t ON t.id = e.id
        """
    )


# ---- work ----------------------------------------------------------------------------------
def build_work(con: duckdb.DuckDBPyConnection, sides: _Sides) -> None:
    # One pass over the 380 GB of works. Only the side outputs are held in memory, see the numbers in assemble.smk.
    # The staging column `language` is OpenAIRE's own label.
    con.execute(
        f"""
        CREATE TABLE work AS
        SELECT e.*, l.language AS language_detected, l.confidence AS language_confidence, d.is_ch, d.pred
        FROM stg.work e
        LEFT JOIN {_one_per_id(sides, 'language')} l ON l.id = e.id
        LEFT JOIN {_one_per_id(sides, 'dch')} d ON d.id = e.id
        """
    )


# ---- organization --------------------------------------------------------------------------
def organization_select_sql(sides: _Sides, staging_types: Dict[str, str]) -> str:
    """Staging organization + region, and geolocation/geolocation_source from the geolocation side output only
    where staging geolocation IS NULL. The staging geolocation column type is kept (DOUBLE[] = [lat, lon] or
    STRUCT(lat, lon)); if staging has none, a STRUCT(lat DOUBLE, lon DOUBLE) column is added."""
    has_geo = "geolocation" in staging_types
    geo_type = staging_types.get("geolocation", "STRUCT(lat DOUBLE, lon DOUBLE)")
    overlay = "g.id IS NOT NULL AND g.lat IS NOT NULL AND g.lon IS NOT NULL" + (" AND o.geolocation IS NULL" if has_geo else "")
    point = "[g.lat, g.lon]" if geo_type.endswith("]") else "{'lat': g.lat, 'lon': g.lon}"
    exprs = {
        "geolocation": f"CASE WHEN {overlay} THEN CAST({point} AS {geo_type}) " + ("ELSE o.geolocation END" if has_geo else "END"),
        "geolocation_source": f"CASE WHEN {overlay} THEN g.geolocation_source "
        + ("ELSE o.geolocation_source END" if "geolocation_source" in staging_types else "END"),
        "region": "COALESCE(r.region, " + ("o.region" if "region" in staging_types else "NULL") + ")::VARCHAR",
    }
    replace = [f"{e} AS {c}" for c, e in exprs.items() if c in staging_types]
    added = [f"{e} AS {c}" for c, e in exprs.items() if c not in staging_types]
    star = "o.*" + (f" REPLACE ({', '.join(replace)})" if replace else "")
    return (
        "WITH geo AS (SELECT DISTINCT ON (id) id, lat, lon, geolocation_source "
        f"FROM ({sides.sql('geolocation', 'organization')})), "
        f"reg AS (SELECT DISTINCT ON (id) id, region FROM ({sides.sql('regions', 'organization')})) "
        f"SELECT {', '.join([star] + added)} "
        "FROM stg.organization o LEFT JOIN geo g ON g.id = o.id LEFT JOIN reg r ON r.id = o.id"
    )


def build_organization(con: duckdb.DuckDBPyConnection, sides: _Sides) -> None:
    types = {r[0]: r[1] for r in con.execute("DESCRIBE stg.organization").fetchall()}
    con.execute(f"CREATE TABLE organization AS {organization_select_sql(sides, types)}")


# ---- relation ------------------------------------------------------------------------------
def build_relation(con: duckdb.DuckDBPyConnection, entity: str) -> None:
    """Straight streaming copy. A relation row belongs to the works file when a work/product is on either side
    (product hasAuthorInstitution organization, project produces product), else to the projects file."""
    is_work = f"(COALESCE(sourceType IN {_WORK_TYPES}, false) OR COALESCE(targetType IN {_WORK_TYPES}, false))"
    where = is_work if entity == "work" else f"NOT {is_work}"
    con.execute(f"CREATE TABLE relation AS SELECT * FROM stg.relation WHERE {where}")


# ---- citation ------------------------------------------------------------------------------
def build_citation(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE citation AS SELECT * FROM stg.citation")


# ---- topic / relation_topic ----------------------------------------------------------------
def build_topic(con: duckdb.DuckDBPyConnection, created_at: str) -> None:
    """topic seeded from oa_topics_raw (attached as `oa`), in the shape of enrichment/topic_modelling/schema.py."""
    con.execute(CREATE_TOPIC_SQL)
    con.execute(
        "INSERT INTO topic "
        "SELECT topic_id::INTEGER, subfield_id::VARCHAR, field_id::VARCHAR, domain_id::VARCHAR, topic_name, "
        "subfield_name, field_name, domain_name, keywords::VARCHAR, summary, wikipedia_url, "
        f"TIMESTAMP '{created_at}', NULL "
        "FROM oa.oa_topics_raw QUALIFY row_number() OVER (PARTITION BY topic_id) = 1"
    )


# Same columns as schema.py's relation_topic. The (type, source_id, topic_id) primary key is left out on
# purpose: the INSERT below already yields one row per key, and an ART index over 156M work rows is what
# would blow the memory budget.
CREATE_RELATION_TOPIC_SQL = """
    CREATE TABLE relation_topic (
        type       TEXT    NOT NULL,   -- "project" or "work"
        source_id  UBIGINT NOT NULL,
        topic_id   INTEGER NOT NULL,
        score      FLOAT,
        created_at TIMESTAMP
    )
"""


def build_relation_topic(con: duckdb.DuckDBPyConnection, entity: str, sides: _Sides, created_at: str) -> None:
    """One row per (id, topic_id) of this entity; ids that are not in staging (stale side output) are dropped."""
    con.execute(CREATE_RELATION_TOPIC_SQL)
    con.execute(
        f"INSERT INTO relation_topic SELECT '{entity}', t.id, t.topic_id, t.score::FLOAT, TIMESTAMP '{created_at}' "
        f"FROM (SELECT DISTINCT ON (id, topic_id) id, topic_id, score FROM ({sides.sql('topics')})) t "
        f"SEMI JOIN stg.{entity} e ON e.id = t.id"
    )


# ---- logging / sanity ----------------------------------------------------------------------
def _pct(n: int, total: int) -> str:
    return f"{n:,} ({100 * n / total:.1f}%)" if total else f"{n:,}"


def log_project_stats(con: duckdb.DuckDBPyConnection) -> Dict[str, int]:
    row = con.execute(
        "SELECT count(*), count(*) FILTER (WHERE is_translated), count(pred), count(*) FILTER (WHERE is_ch), "
        "count(*) FILTER (WHERE len(minority_qid) > 0), count(*) FILTER (WHERE pillars <> 0), count(theme) "
        "FROM project"
    ).fetchone()
    stats = dict(zip(["rows", "translated", "dch", "dch_is_ch", "minorities", "pillars", "theme"], row))
    n = stats["rows"]
    logging.info(
        f"project: {n:,} rows | translated {_pct(stats['translated'], n)} | dch {_pct(stats['dch'], n)} "
        f"(is_ch {stats['dch_is_ch']:,}) | minorities {_pct(stats['minorities'], n)} | "
        f"pillars != 0 {_pct(stats['pillars'], n)} | theme {_pct(stats['theme'], n)}"
    )
    return stats


def log_work_stats(con: duckdb.DuckDBPyConnection) -> Dict[str, int]:
    row = con.execute(
        f"SELECT count(*), count(*) FILTER (WHERE language_detected = '{ENGLISH}'), count(pred), count(*) FILTER (WHERE is_ch) FROM work"
    ).fetchone()
    stats = dict(zip(["rows", "english", "dch", "dch_is_ch"], row))
    logging.info(
        f"work: {stats['rows']:,} rows | English {_pct(stats['english'], stats['rows'])} | "
        f"dch {_pct(stats['dch'], stats['english'])} of the English works (is_ch {stats['dch_is_ch']:,})"
    )
    return stats


def log_organization_stats(con: duckdb.DuckDBPyConnection, sides: _Sides) -> Dict[str, int]:
    types = {r[0]: r[1] for r in con.execute("DESCRIBE stg.organization").fetchall()}
    unset = "AND o.geolocation IS NULL" if "geolocation" in types else ""
    overlaid = con.execute(
        "SELECT count(*) FROM stg.organization o JOIN "
        f"(SELECT DISTINCT id FROM ({sides.sql('geolocation', 'organization')}) WHERE lat IS NOT NULL AND lon IS NOT NULL) g "
        f"ON g.id = o.id WHERE true {unset}"
    ).fetchone()[0]
    n, with_region = con.execute("SELECT count(*), count(region) FROM organization").fetchone()
    logging.info(f"organization: {n:,} rows | region {_pct(with_region, n)} | geolocation overlay {_pct(overlaid, n)}")
    return {"rows": n, "region": with_region, "geolocation_overlay": overlaid}


def check_row_count(con: duckdb.DuckDBPyConnection, table: str) -> None:
    """A duplicated key in a side output would multiply rows."""
    rows, expected = con.execute(f"SELECT (SELECT count(*) FROM {table}), (SELECT count(*) FROM stg.{table})").fetchone()
    if rows != expected:
        raise AssembleError(f"{table}: {rows:,} rows assembled but staging has {expected:,}")


def warn_about_unknown_topics(con: duckdb.DuckDBPyConnection) -> None:
    unknown = fetch_value(con, "SELECT count(*) FROM relation_topic WHERE topic_id NOT IN (SELECT id FROM topic)")
    if unknown:
        logging.warning(f"relation_topic: {unknown:,} rows point at a topic_id missing from topic")


def log_row_counts(con: duckdb.DuckDBPyConnection, tables: Sequence[str]) -> Stats:
    stats = {table: {"rows": fetch_value(con, f"SELECT count(*) FROM {table}")} for table in tables}
    for table, counts in stats.items():
        logging.info(f"{table}: {counts['rows']:,} rows")
    return stats


# ---- run -----------------------------------------------------------------------------------
def _apply_limits(con: duckdb.DuckDBPyConnection, mem_mb: int, threads: int, spill_dir: Path) -> None:
    # apply_duckdb_limits' headroom, but never below half the budget so a small dev --mem-mb still works
    limit_mb = max(mem_mb - DUCKDB_MEM_HEADROOM_MB, mem_mb // 2)
    con.execute(f"SET memory_limit='{limit_mb}MB'")
    con.execute(f"SET threads={int(threads)}")
    con.execute(f"SET temp_directory={sql_str(spill_dir)}")
    con.execute("SET preserve_insertion_order=false")  # lower memory for the big CTAS/INSERTs; row order is meaningless here


def _discard(*paths: Path) -> None:
    for p in paths:
        if p.is_dir():
            shutil.rmtree(p, ignore_errors=True)
        else:
            p.unlink(missing_ok=True)


@contextmanager
def _new_database(out: Path, mem_mb: int, threads: int, tmp_dir: Optional[Union[str, Path]]) -> Iterator[duckdb.DuckDBPyConnection]:
    """Connection to `<out>.tmp`, which replaces `out` only when the block succeeds."""
    tmp, tmp_wal = out.with_name(out.name + ".tmp"), out.with_name(out.name + ".tmp.wal")
    spill = Path(tmp_dir) if tmp_dir else out.with_name(out.name + ".spill")
    out.parent.mkdir(parents=True, exist_ok=True)
    _discard(tmp, tmp_wal, spill)  # leftovers of a killed run
    spill.mkdir(parents=True)
    try:
        with duckdb.connect(str(tmp)) as con:
            _apply_limits(con, mem_mb, threads, spill)
            yield con
            con.execute("CHECKPOINT")
        out.with_name(out.name + ".wal").unlink(missing_ok=True)  # a stale wal must never be replayed onto the new file
        os.replace(tmp, out)
    finally:
        _discard(tmp, tmp_wal, spill)


def _check_arguments(
    entity: str, staging_db: Path, skip: Iterable[str], allow_stale: Iterable[str], allow_unfinished: Iterable[str]
) -> None:
    if entity not in FILE_ENRICHMENTS:
        raise AssembleError(f"entity must be project or work, not {entity!r}")
    unknown = {*skip, *allow_stale} - set(SKIPPABLE)
    if unknown:
        raise AssembleError(f"unknown --skip / --allow-stale name(s) {sorted(unknown)}; known: {SKIPPABLE}")
    if allow_unfinished and (entity != "work" or set(allow_unfinished) - set(CAN_BE_UNFINISHED)):
        raise AssembleError(f"--allow-unfinished {sorted(allow_unfinished)} for {entity}s: only possible for {CAN_BE_UNFINISHED} of works")
    if not staging_db.exists():
        raise AssembleError(f"staging duckdb not found: {staging_db}")


def _find_oa_topics_db(oa_topics_db: Optional[Union[str, Path]]) -> Path:
    path = Path(oa_topics_db or get_dumps_paths()["oa_topics"]["path_duck"])
    if not path.exists():
        raise AssembleError(f"oa_topics_raw duckdb not found: {path} (--oa-topics-db)")
    return path


def build_projects_file(con: duckdb.DuckDBPyConnection, sides: _Sides, oa_topics_db: Path, created_at: str) -> Stats:
    con.execute(f"ATTACH {sql_str(oa_topics_db)} AS oa (READ_ONLY)")
    build_organization(con, sides)
    stats = {"organization": log_organization_stats(con, sides)}
    check_row_count(con, "organization")
    build_project(con, sides)
    stats["project"] = log_project_stats(con)
    check_row_count(con, "project")
    build_relation(con, "project")
    build_topic(con, created_at)
    build_relation_topic(con, "project", sides, created_at)
    warn_about_unknown_topics(con)
    return stats | log_row_counts(con, ["relation", "topic", "relation_topic"])


def build_works_file(con: duckdb.DuckDBPyConnection, sides: _Sides, created_at: str) -> Stats:
    build_work(con, sides)
    stats = {"work": log_work_stats(con)}
    check_row_count(con, "work")
    build_relation(con, "work")
    build_citation(con)
    build_relation_topic(con, "work", sides, created_at)
    return stats | log_row_counts(con, ["relation", "citation", "relation_topic"])


def assemble(
    entity: str,
    staging_db: Union[str, Path],
    enrichment_dir: Union[str, Path],
    out: Union[str, Path],
    *,
    skip: Iterable[str] = (),
    mem_mb: int = 200_000,
    threads: int = 4,
    oa_topics_db: Optional[Union[str, Path]] = None,
    tmp_dir: Optional[Union[str, Path]] = None,
    allow_stale: Iterable[str] = (),
    allow_unfinished: Iterable[str] = (),
) -> Stats:
    """Builds the gold duckdb for `entity` ('project' or 'work') at `out`. Returns the logged stats."""
    start = time.time()
    staging_db, out, skip = Path(staging_db), Path(out), set(skip)
    _check_arguments(entity, staging_db, skip, allow_stale, allow_unfinished)
    check_complete(enrichment_dir, entity, skip, allow_unfinished)
    if entity == "project":
        oa_topics_db = _find_oa_topics_db(oa_topics_db)

    logging.info(
        f"assemble {entity}: staging {staging_db}, side outputs {enrichment_dir}, out {out} (skipping: {sorted(skip) or 'nothing'})"
    )
    sides = _Sides(enrichment_dir, entity, skip)
    created_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    with _new_database(out, mem_mb, threads, tmp_dir) as con:
        con.execute(f"ATTACH {sql_str(staging_db)} AS stg (READ_ONLY)")
        check_current(con, enrichment_dir, entity, skip, allow_stale)
        log_unfinished(enrichment_dir, entity, set(allow_unfinished) - skip)
        if entity == "project":
            stats = build_projects_file(con, sides, oa_topics_db, created_at)
        else:
            stats = build_works_file(con, sides, created_at)
    logging.info(f"assemble {entity}: wrote {out} ({out.stat().st_size / 1e6:,.1f} MB, {time.time() - start:,.0f}s)")
    return stats


# ---- cli -----------------------------------------------------------------------------------
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Assemble the core_v4 gold duckdb (projects or works) from staging + side outputs.")
    parser.add_argument("--entity", choices=["project", "work"], required=True)
    parser.add_argument("--variant", choices=["full", "limit"], default="full", help="config block: core_v4 or core_v4_limit")
    parser.add_argument("--staging-db", default=None, help="staging duckdb, read-only (default: config path_duck_staging)")
    parser.add_argument("--enrichment-dir", default=None, help="side-output root (default: config path_enrichment_dir)")
    parser.add_argument("--out", default=None, help="gold duckdb to write (default: config path_duck_projects / path_duck_works)")
    parser.add_argument("--allow-stale", default="", help="comma-separated side outputs to use even though they were computed against a different staging (e.g. nllb: reuse cached translations)")
    parser.add_argument("--skip", default="", help=f"comma-separated side outputs to leave out (defaults stay): {', '.join(SKIPPABLE)}")
    parser.add_argument("--allow-unfinished", default="", help=f"comma-separated side outputs of works to use although some shards are missing: {', '.join(CAN_BE_UNFINISHED)}")
    parser.add_argument("--oa-topics-db", default=None, help="oa_topics_raw duckdb (default: config oa_topics path_duck)")
    parser.add_argument("--tmp-dir", default=None, help="DuckDB spill directory (default: <out>.spill, removed at the end)")
    add_resource_args(parser, default_threads=psutil.cpu_count(logical=False) or 1)
    return parser


def resolve_paths(args: argparse.Namespace) -> tuple:
    """(staging_db, enrichment_dir, out) from the flags, falling back to the variant's config block."""
    staging_db, enrichment_dir, out = args.staging_db, args.enrichment_dir, args.out
    if not (staging_db and enrichment_dir and out):
        r = resolve(
            argparse.Namespace(
                db=args.staging_db, variant=args.variant, enrichment_dir=args.enrichment_dir, shard="0/1",
                limit=None, test=None, entity=args.entity,
            )
        )
        staging_db, enrichment_dir = r.db, r.enrichment_dir
        if not out:
            block = "core_v4_limit" if args.variant == "limit" else "core_v4"
            key = f"path_duck_{args.entity}s" + ("_limit" if args.variant == "limit" else "")
            out = get_pipeline_paths()[block].get(key)
            if not out:
                raise AssembleError(f"no --out given and config/pipelines.yaml {block} has no {key}")
    return staging_db, enrichment_dir, out


def _split_names(value: str) -> List[str]:
    return [name.strip() for name in value.split(",") if name.strip()]


def main(argv: Optional[Sequence[str]] = None) -> None:
    args = build_parser().parse_args(argv)
    setup_logging("core_v4", "assemble")
    try:
        staging_db, enrichment_dir, out = resolve_paths(args)
        assemble(
            args.entity, staging_db, enrichment_dir, out,
            skip=_split_names(args.skip),
            mem_mb=args.mem_mb, threads=args.threads,
            oa_topics_db=args.oa_topics_db, tmp_dir=args.tmp_dir,
            allow_stale=_split_names(args.allow_stale),
            allow_unfinished=_split_names(args.allow_unfinished),
        )
    except AssembleError as e:
        raise SystemExit(f"assemble: {e}") from None


if __name__ == "__main__":
    main()
