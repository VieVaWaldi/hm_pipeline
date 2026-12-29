"""
Coordinates from the Cordis institutions that core_v2 harvested, for the organizations that ROR and Cordis left without any.
Fills coordinates only, no addresses. An organization matches by PIC first, then by name and country, never by name alone.

Two files, both placed by hand:
  - geolocations, table `institution`: `geolocation` is [lon, lat], unlike organization.geolocation
  - institution_pic, table `institution_pic`: usable are the rows with a standard (9 digit) PIC that belongs to exactly one
    institution
Snakemake requires both. Run by hand, a missing file is only a warning: without the geolocations the step is skipped, without
the PICs only name and country are matched.
"""

import logging
from pathlib import Path
from typing import Any, Dict, Optional

import duckdb

from common.database.duck.utils import fetch_value

PIC_COLUMNS = {"institution_id", "pic", "pic_is_standard", "pic_has_multiple_institutions"}

ORGANIZATIONS_WITHOUT_COORDINATES = "SELECT count(*) FROM organization WHERE geolocation IS NULL"


def merge_core_v2_geolocations(
    con: duckdb.DuckDBPyConnection, geolocation_db: Optional[Path], pic_db: Optional[Path]
) -> Dict[str, Any]:
    """Expects the norm_cc macro and the `_organization_legal_name` table."""
    if geolocation_db is None or not geolocation_db.exists():
        logging.warning(f"core_v2 geolocations not found ({geolocation_db}): skipping the core_v2 tier")
        return {"skipped": True}
    con.execute(f"ATTACH '{geolocation_db}' AS core_v2 (READ_ONLY)")
    con.execute(r"""CREATE OR REPLACE TEMP MACRO pic_digits(pic) AS
           nullif(regexp_replace(pic::VARCHAR, '[^0-9]', '', 'g'), '')""")

    stats: Dict[str, Any] = {"skipped": False}
    stats["without_coordinates_before"] = fetch_value(con, ORGANIZATIONS_WITHOUT_COORDINATES)
    stats["institutions"] = _load_institutions(con)
    stats["pic_rows_usable"] = _load_usable_pics(con, pic_db)
    stats.update(_match_organizations(con))
    _write_coordinates(con)
    stats["without_coordinates_after"] = fetch_value(con, ORGANIZATIONS_WITHOUT_COORDINATES)
    logging.info(
        f"core_v2 ({stats['institutions']:,} institutions): organizations matched by PIC: {stats['pic']:,} "
        f"| by name and country: {stats['name_country']:,} | without coordinates before: "
        f"{stats['without_coordinates_before']:,}, after: {stats['without_coordinates_after']:,}"
    )
    return stats


def _load_institutions(con: duckdb.DuckDBPyConnection) -> int:
    con.execute("""CREATE OR REPLACE TEMP TABLE _core_v2_institution AS
           SELECT id, lower(trim(legal_name)) AS name, norm_cc(country) AS country,
                  geolocation[1] AS lon, geolocation[2] AS lat
           FROM core_v2.institution
           WHERE len(geolocation) = 2 AND geolocation[1] BETWEEN -180 AND 180 AND geolocation[2] BETWEEN -90 AND 90""")
    return fetch_value(con, "SELECT count(*) FROM _core_v2_institution")


def _load_usable_pics(con: duckdb.DuckDBPyConnection, pic_db: Optional[Path]) -> int:
    """Builds _core_v2_pic (pic, institution_id), empty when there is no usable file."""
    con.execute("CREATE OR REPLACE TEMP TABLE _core_v2_pic (pic VARCHAR, institution_id VARCHAR)")
    if pic_db is None or not pic_db.exists():
        logging.warning(f"core_v2 institution_pic not found ({pic_db}): name + country path only")
        return 0
    con.execute(f"ATTACH '{pic_db}' AS core_v2_pic (READ_ONLY)")
    columns = con.execute(
        "SELECT column_name FROM duckdb_columns() WHERE database_name = 'core_v2_pic' AND table_name = 'institution_pic'"
    ).fetchall()
    if not PIC_COLUMNS <= {column for (column,) in columns}:
        logging.warning(f"core_v2 institution_pic lacks one of {sorted(PIC_COLUMNS)}: name + country path only")
        return 0

    con.execute("""INSERT INTO _core_v2_pic
           SELECT DISTINCT pic_digits(pic), institution_id::VARCHAR
           FROM core_v2_pic.institution_pic
           WHERE pic_is_standard AND NOT pic_has_multiple_institutions AND pic_digits(pic) IS NOT NULL""")
    usable = fetch_value(con, "SELECT count(*) FROM _core_v2_pic")
    resolved = fetch_value(con, "SELECT count(*) FROM _core_v2_pic p JOIN core_v2.institution i ON i.id = p.institution_id")
    logging.info(f"core_v2 institution_pic: {usable:,} usable rows, {resolved:,} resolve to an institution")
    if usable and not resolved:
        logging.warning("core_v2 institution_pic.institution_id matches no institution.id: PIC path finds nothing")
    return usable


def _match_organizations(con: duckdb.DuckDBPyConnection) -> Dict[str, int]:
    """Builds _core_v2_match, one institution per organization. An institution with a usable PIC is never matched by name:
    its PIC already says which organization it is."""
    con.execute("""CREATE OR REPLACE TEMP TABLE _core_v2_match AS
           WITH organization_pic AS (
               SELECT DISTINCT o.id AS org_id, pic_digits(p.value) AS pic
               FROM organization o, UNNEST(o.pids) AS u(p) WHERE p.scheme = 'PIC'
           ), candidate AS (
               SELECT op.org_id, p.institution_id, 'pic' AS method
               FROM organization_pic op JOIN _core_v2_pic p ON p.pic = op.pic
               UNION ALL
               SELECT n.org_id, i.id, 'name_country'
               FROM _organization_legal_name n JOIN _core_v2_institution i ON i.name = n.name AND i.country = n.country
               WHERE i.id NOT IN (SELECT institution_id FROM _core_v2_pic)
           )
           SELECT c.org_id, c.method, i.lat, i.lon
           FROM candidate c
           JOIN _core_v2_institution i ON i.id = c.institution_id
           JOIN organization o ON o.id = c.org_id AND o.geolocation IS NULL
           QUALIFY row_number() OVER (PARTITION BY c.org_id ORDER BY c.method <> 'pic', i.id) = 1""")
    by_method = dict(con.execute("SELECT method, count(*) FROM _core_v2_match GROUP BY method").fetchall())
    return {"pic": by_method.get("pic", 0), "name_country": by_method.get("name_country", 0)}


def _write_coordinates(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("""UPDATE organization o
           SET geolocation = [m.lat, m.lon], geolocation_source = 'core_v2'
           FROM _core_v2_match m WHERE o.id = m.org_id""")
