"""
Merges Cordis into the core_v4 staging: the EC contribution and role of a participant onto its project -> organization
relation, and addresses and coordinates onto the organization.

A participation is one institution in one Cordis project. Its organization is found by PIC first. Only participations without
any PIC match are tried by name and country, never by name alone, because many institutions share a name.

Expected on the 2026 dump: 87,439 of 142,773 Cordis projects match by grant id, about 90% of the participations by PIC, and
about 68,000 organizations by PIC over both passes.
"""

import logging
from typing import Any, Dict, Tuple

import duckdb

from common.database.duck.utils import fetch_value

# Among the institutions that match an organization: one with coordinates, then with street and city, then the highest id.
INSTITUTION_PREFERENCE = "NOT i.has_geo, NOT (i.street IS NOT NULL AND i.city IS NOT NULL), i.id DESC"


def merge_cordis(con: duckdb.DuckDBPyConnection) -> Dict[str, Any]:
    """Expects Cordis attached as `cordis`, the norm_cc macro and the `_organization_legal_name` table."""
    _add_columns(con)
    _load_institutions(con)
    _load_organization_pics(con)
    stats: Dict[str, Any] = {"projects": _match_projects(con)}
    stats["triplets"] = _match_participations(con)
    stats["relations_enriched"] = _write_contributions(con)

    _choose_institutions_of_participations(con)
    organizations, coordinates = _write_institutions(con, "_participation_institution")
    logging.info(f"organizations matched through a project: {organizations:,} | coordinates from Cordis: {coordinates:,}")

    _choose_institutions_by_pic(con)
    organizations_by_pic, coordinates_by_pic = _write_institutions(con, "_pic_institution")
    logging.info(f"organizations matched by PIC alone: {organizations_by_pic:,} | coordinates from Cordis: {coordinates_by_pic:,}")

    stats["orgs_matched"] = organizations
    stats["geolocation_cordis_project_pass"] = coordinates
    stats["orgs_matched_org_pic"] = organizations_by_pic
    stats["geolocation_cordis_org_pic_pass"] = coordinates_by_pic
    stats["geolocation_cordis"] = coordinates + coordinates_by_pic
    stats["orgs_with_address"] = fetch_value(
        con, "SELECT count(*) FROM organization WHERE address_street IS NOT NULL AND address_city IS NOT NULL"
    )
    logging.info(f"organizations with street and city: {stats['orgs_with_address']:,}")
    return stats


def _percent(part: int, total: int) -> str:
    return f"{100.0 * part / total:.1f}%" if total else "n/a"


def _add_columns(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("ALTER TABLE relation ADD COLUMN cordis_ec_contribution DOUBLE")
    con.execute("ALTER TABLE relation ADD COLUMN cordis_type VARCHAR")
    for column in ("address_street", "address_postalcode", "address_city", "address_country", "nuts3"):
        con.execute(f"ALTER TABLE organization ADD COLUMN {column} VARCHAR")


def _load_institutions(con: duckdb.DuckDBPyConnection) -> None:
    """Cordis stores coordinates as a JSON array [lon, lat]. A missing one is the JSON literal null."""
    con.execute("""CREATE OR REPLACE TEMP TABLE _cordis_institution AS
           SELECT *, coalesce(lat BETWEEN -90 AND 90 AND lon BETWEEN -180 AND 180, false) AS has_geo
           FROM (SELECT id,
                        lower(trim(legal_name))        AS name,
                        norm_cc(country)               AS country,
                        nullif(trim(street), '')       AS street,
                        nullif(trim(postalcode), '')   AS postalcode,
                        nullif(trim(city), '')         AS city,
                        nullif(trim(nuts_level_3), '') AS nuts3,
                        TRY_CAST(json_extract_string(geolocation, '$[0]') AS DOUBLE) AS lon,
                        TRY_CAST(json_extract_string(geolocation, '$[1]') AS DOUBLE) AS lat
                 FROM cordis.institution)""")


def _load_organization_pics(con: duckdb.DuckDBPyConnection) -> None:
    """An organization can have several PICs, and a PIC can sit on several organizations."""
    con.execute("""CREATE OR REPLACE TEMP TABLE _organization_pic AS
           SELECT DISTINCT o.id AS org_id, trim(p.value) AS pic
           FROM organization o, UNNEST(o.pids) AS u(p) WHERE p.scheme = 'PIC' AND p.value IS NOT NULL""")


def _match_projects(con: duckdb.DuckDBPyConnection) -> Dict[str, int]:
    """Builds _project_match by grant id, then by DOI for the Cordis projects still without a match. A Cordis project can
    match several OpenAIRE projects with the same grant id. The join on existing relations picks the right one."""
    con.execute(r"""CREATE OR REPLACE TEMP MACRO norm_doi(d) AS
           nullif(lower(trim(regexp_replace(trim(d), '^(https?://)?(dx\.)?doi\.org/', '', 'i'))), '')""")
    con.execute("""CREATE OR REPLACE TEMP TABLE _project_match AS
           SELECT cp.id AS cordis_project_id, op.id AS project_id, 'grant' AS method
           FROM cordis.project cp JOIN project op ON cp.id_original = op.grantId""")
    con.execute("""INSERT INTO _project_match
           SELECT cp.id, op.id, 'doi'
           FROM cordis.project cp JOIN project op ON norm_doi(cp.doi) = norm_doi(op.doi)
           WHERE cp.id NOT IN (SELECT cordis_project_id FROM _project_match)""")
    by_method = dict(
        con.execute("SELECT method, count(DISTINCT cordis_project_id) FROM _project_match GROUP BY method").fetchall()
    )
    stats = {
        "cordis": fetch_value(con, "SELECT count(*) FROM cordis.project"),
        "grant": by_method.get("grant", 0),
        "doi": by_method.get("doi", 0),
        "matched": fetch_value(con, "SELECT count(DISTINCT cordis_project_id) FROM _project_match"),
    }
    logging.info(
        f"Cordis projects matched: {stats['matched']:,} / {stats['cordis']:,} ({_percent(stats['matched'], stats['cordis'])}) "
        f"| grant id: {stats['grant']:,} | DOI: {stats['doi']:,}"
    )
    return stats


def _match_participations(con: duckdb.DuckDBPyConnection) -> Dict[str, int]:
    """Builds _participation_match: the participations in matched projects with the organizations they belong to."""
    con.execute("""CREATE OR REPLACE TEMP TABLE _participation AS
           SELECT DISTINCT pm.cordis_project_id, pm.project_id, jpi.institution_id,
                  nullif(trim(jpi.organization_id), '') AS pic, jpi.ec_contribution, jpi.type
           FROM _project_match pm JOIN cordis.j_project_institution jpi ON jpi.project_id = pm.cordis_project_id""")
    con.execute("""CREATE OR REPLACE TEMP TABLE _participation_match AS
           SELECT p.*, op.org_id, 'pic' AS method
           FROM _participation p JOIN _organization_pic op ON op.pic = p.pic""")
    con.execute("""INSERT INTO _participation_match
           SELECT p.*, n.org_id, 'name_country'
           FROM _participation p
           JOIN _cordis_institution i ON i.id = p.institution_id
           JOIN _organization_legal_name n ON n.name = i.name AND n.country = i.country
           WHERE NOT EXISTS (SELECT 1 FROM _participation_match m
                             WHERE m.cordis_project_id = p.cordis_project_id AND m.institution_id = p.institution_id
                               AND m.method = 'pic')""")
    count = "count(DISTINCT (cordis_project_id, institution_id))"
    by_method = dict(con.execute(f"SELECT method, {count} FROM _participation_match GROUP BY method").fetchall())
    total = fetch_value(con, f"SELECT {count} FROM _participation")
    matched = fetch_value(con, f"SELECT {count} FROM _participation_match")
    logging.info(
        f"participations in matched projects: {total:,} | matched: {matched:,} ({_percent(matched, total)}) "
        f"| PIC: {by_method.get('pic', 0):,} | name and country: {by_method.get('name_country', 0):,}"
    )
    return {"total": total, "matched": matched, **by_method}


def _write_contributions(con: duckdb.DuckDBPyConnection) -> int:
    """Fills the Cordis columns of project -> organization relations that already exist. A merged organization can be several
    institutions of a project: their contributions are summed, each institution once, and the role is that of the first one.
    Institutions matched by name only count if none matched by PIC."""
    con.execute("""CREATE OR REPLACE TEMP TABLE _contribution AS
           WITH institution AS (
               SELECT * FROM _participation_match
               QUALIFY row_number() OVER (PARTITION BY project_id, org_id, institution_id
                                          ORDER BY method <> 'pic', ec_contribution IS NULL, cordis_project_id,
                                                   ec_contribution DESC, type) = 1
           ), preferred AS (
               SELECT *, row_number() OVER best_first AS position
               FROM institution
               WINDOW best_first AS (PARTITION BY project_id, org_id
                                     ORDER BY method <> 'pic', ec_contribution IS NULL, institution_id)
               QUALIFY method = first_value(method) OVER best_first
           )
           SELECT project_id, org_id, sum(ec_contribution) AS ec_contribution, first(type ORDER BY position) AS type
           FROM preferred GROUP BY project_id, org_id""")
    con.execute("""UPDATE relation r
           SET cordis_ec_contribution = c.ec_contribution, cordis_type = c.type
           FROM _contribution c
           WHERE r.sourceType = 'project' AND r.targetType = 'organization'
             AND r.source = c.project_id AND r.target = c.org_id""")
    enriched = fetch_value(con, "SELECT count(*) FROM relation WHERE cordis_type IS NOT NULL")
    logging.info(f"relation rows enriched with Cordis: {enriched:,}")
    return enriched


def _choose_institutions_of_participations(con: duckdb.DuckDBPyConnection) -> None:
    """One institution per organization matched in a project, PIC matches first."""
    con.execute(f"""CREATE OR REPLACE TEMP TABLE _participation_institution AS
           SELECT m.org_id, i.*
           FROM (SELECT org_id, institution_id, bool_or(method = 'pic') AS by_pic
                 FROM _participation_match GROUP BY org_id, institution_id) m
           JOIN _cordis_institution i ON i.id = m.institution_id
           QUALIFY row_number() OVER (PARTITION BY m.org_id ORDER BY NOT m.by_pic, {INSTITUTION_PREFERENCE}) = 1""")


def _choose_institutions_by_pic(con: duckdb.DuckDBPyConnection) -> None:
    """One institution for each organization still unmatched, by PIC over all of Cordis, also from projects OpenAIRE lacks."""
    con.execute(f"""CREATE OR REPLACE TEMP TABLE _pic_institution AS
           SELECT m.org_id, i.*
           FROM (SELECT DISTINCT op.org_id, jpi.institution_id
                 FROM _organization_pic op
                 JOIN cordis.j_project_institution jpi ON nullif(trim(jpi.organization_id), '') = op.pic
                 WHERE op.org_id NOT IN (SELECT org_id FROM _participation_institution)) m
           JOIN _cordis_institution i ON i.id = m.institution_id
           QUALIFY row_number() OVER (PARTITION BY m.org_id ORDER BY {INSTITUTION_PREFERENCE}) = 1""")


def _write_institutions(con: duckdb.DuckDBPyConnection, institutions: str) -> Tuple[int, int]:
    """Writes the address of each organization's chosen institution, and its coordinates as [lat, lon] where the organization
    has none. Returns the number of organizations and of adopted coordinates."""
    con.execute(f"""UPDATE organization o
           SET address_street     = i.street,
               address_postalcode = i.postalcode,
               address_city       = i.city,
               address_country    = i.country,
               nuts3              = i.nuts3
           FROM {institutions} i WHERE o.id = i.org_id""")
    coordinates = fetch_value(
        con,
        f"""SELECT count(*) FROM organization o JOIN {institutions} i ON o.id = i.org_id
            WHERE o.geolocation IS NULL AND i.has_geo""",
    )
    con.execute(f"""UPDATE organization o
           SET geolocation = [i.lat, i.lon], geolocation_source = 'cordis'
           FROM {institutions} i
           WHERE o.id = i.org_id AND o.geolocation IS NULL AND i.has_geo""")
    return fetch_value(con, f"SELECT count(*) FROM {institutions}"), coordinates
