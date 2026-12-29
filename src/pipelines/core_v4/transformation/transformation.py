"""
Core v4 transformation: builds the core_v4 staging duckdb from the OpenAIRE staging and merges in ROR, Cordis and the
coordinates harvested by core_v2.

The target (`core_v4.path_duck_staging`, or the `core_v4_limit` one) is deleted and rebuilt from scratch on every run.
Persistent caches (path_cache_dir) and enrichment side outputs (path_enrichment_dir) are never touched.

Steps:
  1. Seed: copies the tables of the OpenAIRE staging.
       - work: all, also those without any relation; dates in the future become NULL, country codes are normalised
       - organization, project: all; organization.countryCode is normalised (common.countries)
       - relation: only rows whose work, project and organization exist
       - citation: only rows where both works exist
  2. Duplicate organizations are merged (organization_dedup). Adds organization.mergedIds.
  3. ROR. Adds to organization: rorStatus, rorEstablished, rorTypes, rorLocations, rorRelationships,
     geolocation (DOUBLE[] = [lat, lng]), geolocation_source.
  4. Cordis (cordis_merge). Adds to relation: cordis_ec_contribution, cordis_type; to organization: address_street,
     address_postalcode, address_city, address_country, nuts3.
  5. core_v2 coordinates (core_v2_geolocation).
Coordinates are only ever filled where there are none yet. geolocation_source says which step they came from: 'ror',
'cordis' or 'core_v2'.

Usage:
    uv run python -m pipelines.core_v4.transformation.transformation                       # full run
    uv run python -m pipelines.core_v4.transformation.transformation --mem-mb 64000 --threads 8
    uv run python -m pipelines.core_v4.transformation.transformation --limit 500           # dev sample

--limit N writes ONLY to the `core_v4_limit` paths, so it can never overwrite a full run. The sample is the first N rows of
project, work and organization each, plus the relations and citations between them. The three slices are independent, so few or
no relations are normal. ROR, Cordis and core_v2 are still joined in full.

Prerequisites:
  - OpenAIRE staging (`python -m sources.dumps.openaire.staging`), ROR and Cordis duckdbs
  - Close all notebooks/kernels that have the duckdb files open (DuckDB is single-writer).
"""

import argparse
import logging
import os
import sys
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterator, Optional, Sequence

import duckdb

from common.config.api_runner import get_query_settings
from common.config.dumps import get_dumps_paths
from common.config.pipelines import get_pipeline_paths
from common.countries import register_country_macro
from common.database.duck.resources import add_resource_args, apply_duckdb_limits
from common.database.duck.utils import fetch_value
from common.log.logger import setup_logging
from common.log.timer import log_run_time
from pipelines.core_v4.transformation.cordis_merge import merge_cordis
from pipelines.core_v4.transformation.core_v2_geolocation import merge_core_v2_geolocations
from pipelines.core_v4.transformation.organization_dedup import merge_duplicate_organizations

CORDIS_DB_ENV = "CORE_V4_CORDIS_DB"  # dev only: read this Cordis duckdb instead of the configured full_projects_no_pdfs one


@dataclass
class Paths:
    staging: Path  # OpenAIRE staging (input)
    ror: Path
    cordis: Path
    out: Path  # core_v4 staging (output, rebuilt from scratch)
    core_v2_geo: Optional[Path] = None
    core_v2_pic: Optional[Path] = None


def resolve_paths(
    is_sample: bool,
    staging_db: Optional[str] = None,
    core_v2_geo: Optional[str] = None,
    core_v2_pic: Optional[str] = None,
    cordis_db: Optional[str] = None,
) -> Paths:
    """The configured paths, or the given overrides. A sample only ever gets the `core_v4_limit` output path."""
    pipelines = get_pipeline_paths()
    config = pipelines["core_v4_limit"] if is_sample else pipelines["core_v4"]
    core_v2_geo = core_v2_geo or config.get("path_core_v2_geolocations")
    core_v2_pic = core_v2_pic or config.get("path_core_v2_institution_pic")
    return Paths(
        staging=Path(staging_db or get_dumps_paths()["openaire_dump"]["path_duck_staging"]),
        ror=Path(get_dumps_paths()["ror_dump"]["path_duck"]),
        cordis=Path(
            cordis_db
            or os.environ.get(CORDIS_DB_ENV)
            or get_query_settings()["cordis"].queries["full_projects_no_pdfs"].path_duck
        ),
        out=Path(config["path_duck_staging_limit" if is_sample else "path_duck_staging"]),
        core_v2_geo=Path(core_v2_geo) if core_v2_geo else None,
        core_v2_pic=Path(core_v2_pic) if core_v2_pic else None,
    )


def _reset_outputs(out_db: Path) -> None:
    """Removes the staging duckdb (and a leftover WAL) of a previous run."""
    for path in (out_db, out_db.with_name(out_db.name + ".wal")):
        if path.exists():
            logging.info(f"Removing previous {path}")
            path.unlink()


def _attach_sources(con: duckdb.DuckDBPyConnection, paths: Paths) -> None:
    try:
        con.execute(f"ATTACH '{paths.staging}' AS openaire (READ_ONLY)")
        con.execute(f"ATTACH '{paths.ror}'     AS ror     (READ_ONLY)")
        con.execute(f"ATTACH '{paths.cordis}'  AS cordis  (READ_ONLY)")
    except duckdb.Error as e:
        raise RuntimeError(
            f"Failed to attach a source database: {e}. Close all notebooks/kernels that have these files open."
        ) from e


# ---------------------------------------------------------------------------
# Sources: whole OpenAire staging (full), or a plain independent slice (limit)
# ---------------------------------------------------------------------------
def _define_sources(con: duckdb.DuckDBPyConnection, limit: Optional[int]) -> None:
    """Defines _src_{organization,project,work,relation,citation} that the seed reads."""
    if limit is None:
        for table in ("organization", "project", "work", "relation", "citation"):
            con.execute(f"CREATE OR REPLACE TEMP VIEW _src_{table} AS SELECT * FROM openaire.{table}")
        return

    # Plain independent slice, no FK-chasing: first N rows of each, plus all locally available relations and citations.
    # Tables, not views: a view would pick its N rows again on every read, and not always the same ones.
    for table in ("organization", "project", "work"):
        con.execute(f"CREATE OR REPLACE TEMP TABLE _src_{table} AS SELECT * FROM openaire.{table} LIMIT {limit}")
    con.execute("CREATE OR REPLACE TEMP VIEW _src_relation AS SELECT * FROM openaire.relation")
    con.execute("CREATE OR REPLACE TEMP VIEW _src_citation AS SELECT * FROM openaire.citation")


# ---------------------------------------------------------------------------
# Seed
# ---------------------------------------------------------------------------
def _seed_work(con: duckdb.DuckDBPyConnection) -> Dict[str, int]:
    con.execute("""CREATE OR REPLACE TABLE work AS
           SELECT * REPLACE (
               CASE WHEN publicationDate <= current_date THEN publicationDate END AS publicationDate,
               CASE WHEN countries IS NOT NULL
                    THEN list_sort(list_distinct(list_transform(countries, x -> norm_cc(x)))) END AS countries)
           FROM _src_work""")
    total, future = con.execute(
        "SELECT count(*), count(*) FILTER (WHERE publicationDate > current_date) FROM _src_work"
    ).fetchone()
    logging.info(f"works in staging: {total:,} | future-dated (set to NULL): {future:,}")
    return {"total": total, "future": future}


def _seed_project_and_organization(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE OR REPLACE TABLE project AS SELECT * FROM _src_project")
    con.execute(
        "CREATE OR REPLACE TABLE organization AS "
        "SELECT * REPLACE (norm_cc(countryCode) AS countryCode) FROM _src_organization"
    )


def _seed_relation(con: duckdb.DuckDBPyConnection) -> Dict[str, int]:
    """Copies the relations whose two endpoints were seeded. Returns how many rows a missing project or organization cost
    (OpenAIRE references some that were never harvested)."""
    con.execute("""CREATE OR REPLACE TEMP VIEW _relation_cascade AS
           SELECT * FROM _src_relation WHERE sourceType = 'project' AND targetType = 'organization'
           UNION ALL
           SELECT * FROM _src_relation WHERE sourceType = 'project' AND targetType = 'product'
             AND target IN (SELECT id FROM work)
           UNION ALL
           SELECT * FROM _src_relation WHERE sourceType = 'product' AND targetType = 'organization'
             AND source IN (SELECT id FROM work)""")
    no_project = """(sourceType = 'project' AND source NOT IN (SELECT id FROM project))
                    OR (targetType = 'project' AND target NOT IN (SELECT id FROM project))"""
    no_org = """(sourceType = 'organization' AND source NOT IN (SELECT id FROM organization))
                OR (targetType = 'organization' AND target NOT IN (SELECT id FROM organization))"""
    total, n_no_project, n_no_org, n_dropped = con.execute(
        f"""SELECT count(*), count(*) FILTER (WHERE {no_project}), count(*) FILTER (WHERE {no_org}),
                   count(*) FILTER (WHERE ({no_project}) OR ({no_org}))
            FROM _relation_cascade"""
    ).fetchone()
    logging.info(
        f"relation rows after the works cascade: {total:,}; dropped because the project is missing: {n_no_project:,}, "
        f"the organization is missing: {n_no_org:,} ({n_dropped:,} rows in all)"
    )
    con.execute(
        f"""CREATE OR REPLACE TABLE relation AS
            SELECT * FROM _relation_cascade WHERE NOT (({no_project}) OR ({no_org}))"""
    )
    return {"project": n_no_project, "organization": n_no_org, "dropped": n_dropped}


def _seed_citation(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("""CREATE OR REPLACE TABLE citation AS
           SELECT * FROM _src_citation
           WHERE citing IN (SELECT id FROM work) AND cited IN (SELECT id FROM work)""")


def _seed(con: duckdb.DuckDBPyConnection) -> Dict[str, Any]:
    stats: Dict[str, Any] = _seed_work(con)
    _seed_project_and_organization(con)
    stats["dangling_endpoints"] = _seed_relation(con)
    _seed_citation(con)
    for table in ("organization", "project", "work", "relation", "citation"):
        logging.info(f"  {table}: {fetch_value(con, f'SELECT count(*) FROM {table}'):,} rows")
    return stats


# ---------------------------------------------------------------------------
# ROR
# ---------------------------------------------------------------------------
def _merge_ror(con: duckdb.DuckDBPyConnection) -> int:
    for col, typ in (
        ("rorStatus", "VARCHAR"),
        ("rorEstablished", "INTEGER"),
        ("rorTypes", "VARCHAR[]"),
        ("rorLocations", "JSON"),
        ("geolocation", "DOUBLE[]"),
        ("geolocation_source", "VARCHAR"),
        ("rorRelationships", "JSON"),
    ):
        con.execute(f"ALTER TABLE organization ADD COLUMN {col} {typ}")

    con.execute("""UPDATE organization o
           SET
               rorStatus          = r.status,
               rorEstablished     = r.established,
               rorTypes           = r.types,
               rorLocations       = r.locations::JSON,
               geolocation        = CASE WHEN r.locations[1].geonames_details.lat IS NOT NULL
                                          AND r.locations[1].geonames_details.lng IS NOT NULL
                                         THEN [r.locations[1].geonames_details.lat,
                                               r.locations[1].geonames_details.lng] END,
               geolocation_source = CASE WHEN r.locations[1].geonames_details.lat IS NOT NULL
                                          AND r.locations[1].geonames_details.lng IS NOT NULL
                                         THEN 'ror' END,
               rorRelationships   = r.relationships::JSON
           FROM ror.organizations r
           WHERE o.rorId = r.id""")
    enriched = fetch_value(con, "SELECT COUNT(*) FROM organization WHERE rorStatus IS NOT NULL")
    with_geo = fetch_value(con, "SELECT COUNT(*) FROM organization WHERE geolocation_source = 'ror'")
    logging.info(f"organization rows enriched with ROR: {enriched:,} (with coordinates: {with_geo:,})")
    return enriched


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------
def _verify(con: duckdb.DuckDBPyConnection) -> Dict[str, int]:
    """Logs what the steps filled in, and counts relations that point at nothing."""
    org = con.execute("""SELECT count(*), count(rorStatus), count(geolocation), count(address_city),
                  count(*) FILTER (WHERE geolocation_source = 'ror'), count(*) FILTER (WHERE geolocation_source = 'cordis'),
                  count(*) FILTER (WHERE geolocation_source = 'core_v2')
           FROM organization""").fetchone()
    logging.info(
        f"organization — total: {org[0]:,} | rorStatus: {org[1]:,} | geolocation: {org[2]:,} "
        f"(ror {org[4]:,}, cordis {org[5]:,}, core_v2 {org[6]:,}) | address_city: {org[3]:,}"
    )
    rel = con.execute("SELECT count(*), count(cordis_ec_contribution), count(cordis_type) FROM relation").fetchone()
    logging.info(f"relation — total: {rel[0]:,} | cordis_ec_contribution: {rel[1]:,} | cordis_type: {rel[2]:,}")

    missing_work, missing_endpoint = con.execute("""SELECT
               count(*) FILTER (WHERE (targetType = 'product' AND target NOT IN (SELECT id FROM work))
                                   OR (sourceType = 'product' AND source NOT IN (SELECT id FROM work))),
               count(*) FILTER (WHERE (sourceType = 'project' AND source NOT IN (SELECT id FROM project))
                                   OR (targetType = 'organization' AND target NOT IN (SELECT id FROM organization)))
           FROM relation""").fetchone()
    logging.info(f"relation rows pointing at a missing work (must be 0): {missing_work:,}")
    logging.info(f"relation rows pointing at a missing project or organization (must be 0): {missing_endpoint:,}")
    return {"dangling_relations": missing_work, "relation_missing_endpoints": missing_endpoint}


@contextmanager
def _step(title: str) -> Iterator[None]:
    logging.info(f"--- {title} ---")
    start = datetime.now()
    yield
    log_run_time(start)


def _run_steps(con: duckdb.DuckDBPyConnection, paths: Paths, limit: Optional[int]) -> Dict[str, Any]:
    result: Dict[str, Any] = {}
    with _step("Seeding core tables from OpenAIRE staging"):
        _define_sources(con, limit)
        # Lets DuckDB write the big tables without buffering them in order. After the sources: the limit sample takes the
        # first N rows, which needs the order.
        con.execute("SET preserve_insertion_order=false")
        result["seed"] = _seed(con)
    with _step("Merging duplicate organizations"):
        result["organization_dedup"] = merge_duplicate_organizations(con)
    with _step("Merging ROR into organization"):
        result["ror_enriched"] = _merge_ror(con)
    with _step("Merging Cordis into relation and organization"):
        result["cordis"] = merge_cordis(con)
    with _step("Merging core_v2 coordinates"):
        result["core_v2"] = merge_core_v2_geolocations(con, paths.core_v2_geo, paths.core_v2_pic)
    with _step("Final verification"):
        result.update(_verify(con))
    return result


def build(
    paths: Paths, *, limit: Optional[int] = None, mem_mb: Optional[int] = None, threads: Optional[int] = None
) -> Dict[str, Any]:
    """Rebuilds `paths.out` from scratch. Returns the headline numbers (also logged)."""
    with duckdb.connect() as probe:  # a missing or locked source must fail before the previous output is removed
        _attach_sources(probe, paths)

    start = datetime.now()
    paths.out.parent.mkdir(parents=True, exist_ok=True)
    _reset_outputs(paths.out)
    with duckdb.connect(str(paths.out)) as con:
        if mem_mb is not None and threads is not None:
            apply_duckdb_limits(con, mem_mb, threads)
        _attach_sources(con, paths)
        register_country_macro(con)  # norm_cc(c)
        result = _run_steps(con, paths, limit)
    log_run_time(start)
    logging.info(f"Database: {paths.out}")
    return result


def _parse_args(argv: Optional[Sequence[str]]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Core v4 transformation: seed from OpenAIRE staging, merge duplicate organizations, ROR, Cordis and core_v2."
    )
    parser.add_argument(
        "--staging-db",
        default=None,
        help="OpenAIRE staging duckdb (default: config openaire_dump.path_duck_staging)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        metavar="N",
        help="dev sample: first N rows each of project/work/organization, written to the core_v4_limit paths",
    )
    parser.add_argument(
        "--core-v2-geo",
        default=None,
        help="core_v2 geolocations duckdb (default: config path_core_v2_geolocations)",
    )
    parser.add_argument(
        "--core-v2-pic",
        default=None,
        help="core_v2 institution_pic duckdb, a separate file (default: config path_core_v2_institution_pic)",
    )
    parser.add_argument(
        "--cordis-db",
        default=None,
        help=f"Cordis duckdb to join (default: ${CORDIS_DB_ENV}, or config cordis full_projects_no_pdfs)",
    )
    add_resource_args(parser, default_threads=32)
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> None:
    args = _parse_args(argv)
    setup_logging("transformation", "core_v4")
    paths = resolve_paths(args.limit is not None, args.staging_db, args.core_v2_geo, args.core_v2_pic, args.cordis_db)

    logging.info(f"CORE V4 TRANSFORMATION ({'full' if args.limit is None else f'sample of {args.limit} rows per table'})")
    logging.info(f"Target:                  {paths.out}")
    logging.info(f"OpenAIRE staging:        {paths.staging}")
    logging.info(f"ROR:                     {paths.ror}")
    logging.info(f"Cordis:                  {paths.cordis}")
    logging.info(f"core_v2 geolocation:     {paths.core_v2_geo}")
    logging.info(f"core_v2 institution_pic: {paths.core_v2_pic}")
    logging.info(f"Resources:               {args.mem_mb:,} MB, {args.threads} threads")

    try:
        build(paths, limit=args.limit, mem_mb=args.mem_mb, threads=args.threads)
    except RuntimeError as e:
        logging.error(str(e))
        sys.exit(1)


if __name__ == "__main__":
    main()
