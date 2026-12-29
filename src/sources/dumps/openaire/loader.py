"""
OpenAIRE Dump Ingestion - Load into DuckDB

Loads 5 tables in order:
  1. organization
  2. project
  3. work          (from publication/ only, so no datasets or software)
  4. relation      (from RELATION_DIRS; rows with a product only if that product is in work)
  5. citation      (from product_Cites/, only the two ids: citing, cited; unfiltered, so the
                    ids can also be datasets or software that are not in work)

Target: single openaire.duckdb file.

The columns come from schema.py. Before anything is loaded, a few files per folder are compared with
it, and the loader stops if OpenAIRE changed its fields.

Pass --limit N to load only the first N files (sorted) per entity directory
instead of the full dump — a fast local test load. Omit it (or --limit 0) for
a full production load. With a small --limit, `relation` will likely come out
near-empty since it depends on `work` rows that may not
overlap with the small sample — expected, same "Limit Runs" caveat as the
root README's.
"""

import argparse
import logging
import math
from datetime import datetime
from pathlib import Path

import duckdb

from common.database.duck.create_connection import create_duck_connection
from common.database.duck.resources import DEFAULT_MEM_MB, add_resource_args, apply_duckdb_limits
from common.errors.error_handling import log_and_exit
from common.file_handling.file_utils import ensure_path_exists
from common.config.dumps import get_dumps_paths
from common.log.logger import setup_logging
from common.log.timer import log_run_time
from sources.dumps.openaire.schema import (
    CITATION,
    ORGANIZATION,
    PROJECT,
    RELATION,
    RELATION_OPTIONAL,
    WORK,
    WORK_NOT_LOADED,
)


# Dumps from 2026-06 onward split the old unified relation/ directory into one
# directory per relType.name instead. Of those, these three are the ones the
# filter below keeps (relType.type affiliation/outcome/participation) -- see
# src/sources/dumps/openaire/documentation/ for how this was derived. Each
# edge is stored once here (e.g. product_hasAuthorInstitution only, not also
# its old inverse organization/isAuthorInstitutionOf); the filter already
# checks both sourceType and targetType for 'product' so no edges are lost,
# just the old duplicate mirrored copies.
RELATION_DIRS = ["product_hasAuthorInstitution", "project_produces", "project_hasParticipant"]

EXPECTED_FIELDS_PER_FOLDER = {
    "organization": {*ORGANIZATION},
    "project": {*PROJECT},
    "publication": {*WORK, *WORK_NOT_LOADED},
    **{folder: {*RELATION} for folder in RELATION_DIRS},
    "product_Cites": {*RELATION},
}

SCHEMA_CHECK_FILES = 20


def _list_dump_files(folder: Path, limit: int) -> list[Path]:
    """All files of the folder sorted by name, or (if limit > 0) only the first `limit`."""
    files = sorted(folder.glob("*.json.gz"))
    if not files:
        raise FileNotFoundError(f"No *.json.gz files found in {folder}")
    return files[:limit] if limit > 0 else files


def _paths_to_sql_list(files: list[Path]) -> str:
    quoted = ", ".join(f"'{f}'" for f in files)
    return f"[{quoted}]"


def _files_to_load_as_sql(source: Path, folders: list[str], limit: int) -> str:
    """Returns a DuckDB read_json() source arg: one glob per folder, or (if limit > 0)
    the first `limit` files of each folder."""
    if limit <= 0:
        return _paths_to_sql_list([source / folder / "*.json.gz" for folder in folders])
    return _paths_to_sql_list([file for folder in folders for file in _list_dump_files(source / folder, limit)])


def _schema_to_sql_columns(schema: dict[str, str]) -> str:
    """Renders a dict of schema.py as the columns argument of read_json()."""
    columns = ", ".join(f"'{name}': '{duckdb_type}'" for name, duckdb_type in schema.items())
    return f"columns={{{columns}}}"


def _read_field_names_from_sample(files: list[Path]) -> set[str]:
    """The top-level field names DuckDB finds in a sample spread evenly over the files."""
    sample = files[:: math.ceil(len(files) / SCHEMA_CHECK_FILES)]
    with duckdb.connect() as con:
        described = con.execute(f"""
            DESCRIBE SELECT * FROM read_json({_paths_to_sql_list(sample)},
                format='newline_delimited', compression='gzip', union_by_name=true)
        """).fetchall()
    return {row[0] for row in described}


def stop_if_schema_changed(source: Path, limit: int) -> None:
    """With given columns, DuckDB silently ignores a new field and fills a removed one with null."""
    logging.info("--- Checking the fields of the dump ---")
    changed = False
    for folder, expected in EXPECTED_FIELDS_PER_FOLDER.items():
        found = _read_field_names_from_sample(_list_dump_files(source / folder, limit))
        unknown = sorted(found - expected)
        missing = sorted(expected - found - {*RELATION_OPTIONAL})
        if unknown or missing:
            changed = True
            logging.error(f"{folder}: not in schema.py: {unknown}, not in the files: {missing}")
    if changed:
        log_and_exit("OpenAIRE changed its schema. Nothing was loaded, update schema.py first")


def _log_row_count_and_time(con, table: str, start: datetime) -> None:
    log_run_time(start)
    count = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    logging.info(f"{table} rows: {count:,}")


def load_organization(con, source: Path, limit: int) -> None:
    logging.info("--- Loading organization ---")
    start = datetime.now()
    con.execute(f"""
        CREATE OR REPLACE TABLE organization AS
        SELECT * FROM read_json({_files_to_load_as_sql(source, ["organization"], limit)},
            format='newline_delimited', compression='gzip', {_schema_to_sql_columns(ORGANIZATION)})
    """)
    _log_row_count_and_time(con, "organization", start)


def load_project(con, source: Path, limit: int) -> None:
    logging.info("--- Loading project ---")
    start = datetime.now()
    con.execute(f"""
        CREATE OR REPLACE TABLE project AS
        SELECT * FROM read_json({_files_to_load_as_sql(source, ["project"], limit)},
            format='newline_delimited', compression='gzip', {_schema_to_sql_columns(PROJECT)})
    """)
    _log_row_count_and_time(con, "project", start)


def load_work(con, source: Path, limit: int) -> None:
    """Bad publication dates (e.g. 0001-12-30) stay as they are, the staging cleans them."""
    logging.info("--- Loading work ---")
    start = datetime.now()
    con.execute(f"""
        CREATE OR REPLACE TABLE work AS
        SELECT * FROM read_json({_files_to_load_as_sql(source, ["publication"], limit)},
            format='newline_delimited', compression='gzip', {_schema_to_sql_columns(WORK)})
    """)
    _log_row_count_and_time(con, "work", start)


def load_relation(con, source: Path, limit: int) -> None:
    """Only affiliation, outcome and participation. A product in a relation must be in `work`, which is loaded
    from publication/ only, so this must run after load_work and keeps publications only."""
    logging.info("--- Loading relation ---")
    start = datetime.now()
    con.execute(f"""
        CREATE OR REPLACE TABLE relation AS
        SELECT r.*
        FROM read_json({_files_to_load_as_sql(source, RELATION_DIRS, limit)},
            format='newline_delimited', compression='gzip', {_schema_to_sql_columns(RELATION)}) r
        WHERE r.relType.type IN ('affiliation', 'outcome', 'participation')
          AND (
              (r.sourceType = 'product' AND r.source IN (SELECT id FROM work))
              OR (r.targetType = 'product' AND r.target IN (SELECT id FROM work))
              OR (r.sourceType != 'product' AND r.targetType != 'product')
          )
    """)
    _log_row_count_and_time(con, "relation", start)
    type_dist = con.execute("""
        SELECT relType.type, COUNT(*) as cnt
        FROM relation
        GROUP BY relType.type ORDER BY cnt DESC
    """).fetchall()
    logging.info("relation type distribution:")
    for row in type_dist:
        logging.info(f"  {row[0]}: {row[1]:,}")


def load_citation(con, source: Path, limit: int) -> None:
    logging.info("--- Loading citation ---")
    start = datetime.now()
    con.execute(f"""
        CREATE OR REPLACE TABLE citation AS
        SELECT source AS citing, target AS cited
        FROM read_json({_files_to_load_as_sql(source, ["product_Cites"], limit)},
            format='newline_delimited', compression='gzip', {_schema_to_sql_columns(CITATION)})
    """)
    _log_row_count_and_time(con, "citation", start)


def log_samples(con) -> None:
    schema_work = con.execute("DESCRIBE work").df()
    logging.info(f"work schema:\n{schema_work.to_string(index=False)}")

    sample_work = con.execute("""
        SELECT id, mainTitle, publicationDate, publisher, language.code
        FROM work LIMIT 3
    """).df()
    logging.info(f"work sample:\n{sample_work.to_string(index=False)}")

    sample_rel = con.execute("""
        SELECT source, sourceType, target, targetType, relType.type, relType.name
        FROM relation LIMIT 5
    """).df()
    logging.info(f"relation sample:\n{sample_rel.to_string(index=False)}")


def run_loader(limit: int = 0, mem_mb: int = DEFAULT_MEM_MB, threads: int = 32):
    config = get_dumps_paths()["openaire_dump"]
    source = Path(config["path_raw"])
    db = Path(config["path_duck"])
    ensure_path_exists(db)

    logging.info("OPENAIRE DUMP INGESTION")
    logging.info(f"Source: {source}")
    logging.info(f"Target: {db}")
    logging.info(f"Limit: {limit if limit > 0 else 'none (full load)'} files/entity")

    start = datetime.now()
    stop_if_schema_changed(source, limit)

    con = create_duck_connection(str(db))
    apply_duckdb_limits(con, mem_mb, threads)
    load_organization(con, source, limit)
    load_project(con, source, limit)
    load_work(con, source, limit)
    load_relation(con, source, limit)
    load_citation(con, source, limit)
    log_samples(con)
    con.close()

    logging.info(f"DuckDB file size: {db.stat().st_size / (1024 ** 2):,.1f} MB")
    log_run_time(start)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="OpenAIRE Dump Loader")
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        metavar="N",
        help="Load only the first N files (sorted) per entity directory, "
        "instead of the full dump. Omit for a full load. Default: 1000 when "
        "passed with no value.",
        nargs="?",
        const=1000,
    )
    add_resource_args(parser, default_threads=32)
    args = parser.parse_args()

    setup_logging("loader", "openaire_dump")
    run_loader(limit=args.limit, mem_mb=args.mem_mb, threads=args.threads)
