"""
OpenAIRE Staging — Transform openaire_raw.duckdb → openaire_staging_v4.duckdb

Applies per table:
  - ID hashing (organization, project, work): id → hash(id) as new PK; old id kept as openaireId
  - Column sanitization via DuckDB macros (common.sanitizers.duck_macros)
  - Struct unpacking: country → countryCode; countries → list of codes; pids → rorId, wikiId, doi
  - Column drops, renames, row filters
  - frameworkProgrammes extraction from fundings[].fundingStream
  - relation: hash source and target in place
  - citation: hash citing and cited, keep only rows where both are in work
"""

import argparse
import logging
from datetime import datetime
from pathlib import Path

from common.database.duck.create_connection import create_duck_connection
from common.file_handling.file_utils import ensure_path_exists
from common.sanitizers.duck_macros import register_sanitizer_macros
from common.config.dumps import get_dumps_paths
from common.log.logger import setup_logging
from common.log.timer import log_run_time

setup_logging("staging", "openaire")

# Headroom kept below the job's total mem_mb (SLURM resources: block) for
# the OS/process overhead outside DuckDB's own buffer manager.
DUCKDB_MEM_HEADROOM_MB = 40_000

_parser = argparse.ArgumentParser(description="OpenAIRE Staging")
_parser.add_argument(
    "--mem-mb",
    type=int,
    default=200_000,
    help="Total memory available to this job (matches the SLURM resources: "
    "mem_mb in orchestration/rules/dumps/openaire.smk). DuckDB's own memory_limit is "
    "set to this minus DUCKDB_MEM_HEADROOM_MB.",
)
_parser.add_argument("--threads", type=int, default=32)
_args = _parser.parse_args()

config = get_dumps_paths()["openaire_dump"]
RAW_DB = Path(config["path_duck"])
STAGING_DB = Path(config["path_duck_staging_v4"])

ensure_path_exists(STAGING_DB)

# Staging is a full rebuild (plain CREATE TABLE), so a leftover file from an
# aborted/previous run would fail with "table already exists". Start clean.
for stale in (STAGING_DB, STAGING_DB.with_name(STAGING_DB.name + ".wal")):
    if stale.exists():
        logging.warning(f"Removing existing staging file: {stale}")
        stale.unlink()

logging.info("OPENAIRE STAGING")
logging.info(f"Source: {RAW_DB}")
logging.info(f"Target: {STAGING_DB}")

con = create_duck_connection(str(STAGING_DB))
con.execute(f"SET memory_limit='{_args.mem_mb - DUCKDB_MEM_HEADROOM_MB}MB'")
con.execute(f"SET threads={_args.threads}")

con.execute(f"ATTACH '{RAW_DB}' AS raw (READ_ONLY)")

total_start = datetime.now()


# -------------------------------------------------------------------------
# Register sanitizer macros (SQL, parallel; mirrors common/sanitizers/parse_text.py)
# -------------------------------------------------------------------------
register_sanitizer_macros(con)


# -------------------------------------------------------------------------
# 1. ORGANIZATION
# -------------------------------------------------------------------------
logging.info("--- Staging organization ---")
t = datetime.now()

con.execute(
    """
    CREATE TABLE organization AS
    SELECT
        hash(id)                                                            AS id,
        id                                                                  AS openaireId,
        sanitize_name(legalName)                                            AS legalName,
        sanitize_name(legalShortName)                                       AS legalShortName,
        sanitize_url(websiteUrl)                                            AS websiteUrl,
        list_filter(
            list_transform(alternativeNames, x -> sanitize_name(x)),
            x -> x IS NOT NULL
        )                                                                   AS alternativeNames,
        country.code                                                        AS countryCode,
        (list_filter(pids, p -> p.scheme = 'ROR'))[1].value                 AS rorId,
        (list_filter(pids, p -> p.scheme = 'Wikidata'))[1].value            AS wikiId,
        pids                                                                AS pids
    FROM raw.organization
"""
)

log_run_time(t)
count = con.execute("SELECT COUNT(*) FROM organization").fetchone()[0]
logging.info(f"organization rows: {count:,}")


# -------------------------------------------------------------------------
# 2. PROJECT
# -------------------------------------------------------------------------
logging.info("--- Staging project ---")
t = datetime.now()

# doi: core_v4 falls back to it when a project does not match Cordis by grant id.
con.execute(
    """
    CREATE TABLE project AS
    SELECT
        hash(id)                                                            AS id,
        id                                                                  AS openaireId,
        code                                                                AS grantId,
        sanitize_title(title)                                               AS title,
        sanitize_string(acronym)                                            AS acronym,
        sanitize_url(websiteUrl)                                            AS websiteUrl,
        CASE WHEN year(startDate) < 1000 OR year(startDate) > 3000 THEN NULL ELSE startDate END  AS startDate,
        CASE WHEN year(endDate)   < 1000 OR year(endDate)   > 3000 THEN NULL ELSE endDate   END  AS endDate,
        sanitize_string(callIdentifier)                                     AS callIdentifier,
        sanitize_string(keywords)                                           AS keywords,
        openAccessMandateForPublications,
        openAccessMandateForDataset,
        list_filter(
            list_transform(subjects, x -> sanitize_string(x)),
            x -> x IS NOT NULL
        )                                                                   AS subjects,
        fundings,
        list_distinct(list_filter(
            list_transform(
                fundings,
                f -> CASE
                    WHEN f.fundingStream IS NOT NULL
                     AND f.fundingStream.id IS NOT NULL
                     AND contains(f.fundingStream.id, '::')
                    THEN string_split(f.fundingStream.id, '::')[2]
                    ELSE NULL
                END
            ),
            x -> x IS NOT NULL AND x != ''
        ))                                                                  AS frameworkProgrammes,
        sanitize_content(summary)                                           AS summary,
        (list_filter(pids, p -> p.scheme = 'doi'))[1].value                 AS doi,
        granted
    FROM raw.project
    WHERE title IS NOT NULL
      AND lower(trim(title)) != 'unidentified'
"""
)

log_run_time(t)
count = con.execute("SELECT COUNT(*) FROM project").fetchone()[0]
logging.info(f"project rows: {count:,}")


# -------------------------------------------------------------------------
# 3. WORK  (raw table is named 'work', loaded from publication/ only)
# -------------------------------------------------------------------------
logging.info("--- Staging work ---")
t = datetime.now()

# countries: codes only, label and provenance are redundant.
con.execute(
    """
    CREATE TABLE work AS
    SELECT
        hash(id)                                                            AS id,
        id                                                                  AS openaireId,
        sanitize_title(mainTitle)                                           AS title,
        CASE WHEN year(publicationDate) < 1000 OR year(publicationDate) > 3000
             THEN NULL ELSE publicationDate END                             AS publicationDate,
        sanitize_name(publisher)                                            AS publisher,
        openAccessColor,
        isGreen,
        isInDiamondJournal,
        publiclyFunded,
        language,
        bestAccessRight,
        authors,
        subjects,
        list_filter(
            list_transform(descriptions, x -> sanitize_content(x)),
            x -> x IS NOT NULL
        )                                                                   AS descriptions,
        pids,
        sources,
        formats,
        instances,
        indicators.citationImpact.citationCount                             AS citationCount,
        indicators.citationImpact.influence                                 AS influence,
        indicators.usageCounts.views                                        AS views,
        list_distinct(list_transform(countries, c -> c.code))               AS countries,
        container
    FROM raw.work
"""
)

log_run_time(t)
count = con.execute("SELECT COUNT(*) FROM work").fetchone()[0]
logging.info(f"work rows: {count:,}")


# -------------------------------------------------------------------------
# 4. RELATION  (hash source and target)
# -------------------------------------------------------------------------
logging.info("--- Staging relation ---")
t = datetime.now()

con.execute(
    """
    CREATE TABLE relation AS
    SELECT
        hash(source)    AS source,
        sourceType,
        hash(target)    AS target,
        targetType,
        relType,
        provenance,
        validated
    FROM raw.relation
"""
)

log_run_time(t)
count = con.execute("SELECT COUNT(*) FROM relation").fetchone()[0]
logging.info(f"relation rows: {count:,}")


# -------------------------------------------------------------------------
# 5. CITATION  (hash citing and cited, both must be in work)
# -------------------------------------------------------------------------
logging.info("--- Staging citation ---")
t = datetime.now()

# Compares the hashed ids, not the strings, to keep the join small in memory.
con.execute(
    """
    CREATE TABLE citation AS
    SELECT
        hash(citing)    AS citing,
        hash(cited)     AS cited
    FROM raw.citation
    WHERE hash(citing) IN (SELECT id FROM work)
      AND hash(cited) IN (SELECT id FROM work)
"""
)

log_run_time(t)
count = con.execute("SELECT COUNT(*) FROM citation").fetchone()[0]
raw_count = con.execute("SELECT COUNT(*) FROM raw.citation").fetchone()[0]
logging.info(f"citation rows: {count:,} kept of {raw_count:,} (both ends in work)")


# -------------------------------------------------------------------------
# VERIFY
# -------------------------------------------------------------------------
logging.info("--- Final verification ---")

for table in ["organization", "project", "work", "relation", "citation"]:
    count = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    logging.info(f"  {table}: {count:,} rows")

staging_size_mb = STAGING_DB.stat().st_size / (1024**2)
logging.info(f"Staging DuckDB size: {staging_size_mb:,.1f} MB")

log_run_time(total_start)
logging.info(f"Database location: {STAGING_DB}")

con.close()
