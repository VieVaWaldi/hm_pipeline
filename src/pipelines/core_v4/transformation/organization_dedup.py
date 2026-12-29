"""
Merges the organizations that OpenAIRE lists more than once, and points their relations at the record that is kept.

Some rorIds in OpenAIRE are wrong: "Landmark College" carries the one of "Lane College". So a rorId only counts as confirmed if
ROR lists the name of the record for it. A record with an unconfirmed rorId is merged only with records of the same rorId and
the same name. It keeps its rorId, which still counts as a different one in the rules below.

Rules:
  1. Records with the same confirmed rorId are the same organization.
  2. Records with the same name and the same country are the same organization, unless they carry different rorIds.
  3. A record without a country belongs to the records of its name that have one, if that name exists in exactly one country
     and carries at most one rorId.
  4. Records without a country and rorId are the same organization, all of their name, if a project lists two of them.
  5. Without a shared project they are the same organization if no record of the name has a country, the name carries at most
     one rorId, and it has at least two words. Generic names are protected by this: "Ministry of Health" exists with many
     countries, so its records without a country stay separate. A single word is too often an abbreviation.
Names are compared as name keys: lower case, no accents, everything but letters and digits is one space.

Each record is put into one group directly, there is no chaining of pairs. A record with a rorId goes to the group of that
rorId. A record without one has a single name, and joins the confirmed rorId of that name only if the name carries no other. A
group can therefore never hold two rorIds. It can hold two countries, but only when records with the same rorId (rule 1) bring
different names or countries together.
"""

import logging
from typing import Dict

import duckdb

from common.database.duck.utils import fetch_value

FILLED_COLUMNS = ("legalName", "legalShortName", "websiteUrl", "countryCode", "rorId", "wikiId")

RULE_NAMES = {
    "same_ror": "same rorId and a name ROR knows",
    "name_and_country": "same name and country",
    "name_without_country": "same name, one side without a country",
    "shared_project": "same name without a country, listed together in a project",
    "name_only": "same name without any country, at least two words",
}


def merge_duplicate_organizations(con: duckdb.DuckDBPyConnection) -> Dict[str, int]:
    """Expects ROR attached as `ror`. Rewrites `organization` and `relation` and adds organization.mergedIds. Returns the merged
    records per rule and the number of collapsed relation rows. Leaves `_organization_legal_name` behind for the matching by name."""
    _load_ror_names(con)
    _correct_ror_ids(con)
    _load_name_keys(con)
    _summarize_names(con)
    _group_records(con)
    _choose_kept_records(con)
    stats = _count_merged_records(con)
    _collect_legal_names(con)
    stats["relations_collapsed"] = _repoint_relations(con)
    _merge_records(con)
    logging.info(f"organizations after merging: {fetch_value(con, 'SELECT count(*) FROM organization'):,}")
    return stats


def _load_ror_names(con: duckdb.DuckDBPyConnection) -> None:
    """Builds _ror_name (rorId, name_key), every name ROR lists for an id."""
    con.execute(r"""CREATE OR REPLACE TEMP MACRO name_key(name) AS
           nullif(trim(regexp_replace(lower(strip_accents(name)), '[^\p{L}\p{N}]+', ' ', 'g')), '')""")
    con.execute("""CREATE OR REPLACE TEMP TABLE _ror_name AS
           SELECT DISTINCT r.id AS rorId, name_key(n.name.value) AS name_key
           FROM ror.organizations r, UNNEST(r.names) AS n(name)""")


def _correct_ror_ids(con: duckdb.DuckDBPyConnection) -> None:
    """Some records have several ROR ids in their pids, and the OpenAIRE staging takes the first as rorId, which is often wrong:
    "University of Pennsylvania" got the one of its press. If ROR does not list the record's name for the rorId, but does for
    exactly one other id in the pids, that one is used. With several there is no telling which is right."""
    con.execute("""CREATE OR REPLACE TEMP TABLE _corrected_ror AS
           SELECT o.id, any_value(r.rorId) AS rorId
           FROM organization o, UNNEST(o.pids) AS u(pid)
           JOIN _ror_name r ON r.rorId = pid.value AND r.name_key = name_key(o.legalName)
           WHERE pid.scheme = 'ROR'
           GROUP BY o.id, o.rorId
           HAVING count(DISTINCT r.rorId) = 1 AND any_value(r.rorId) <> o.rorId""")
    con.execute("UPDATE organization o SET rorId = c.rorId FROM _corrected_ror c WHERE c.id = o.id")
    corrected = fetch_value(con, "SELECT count(*) FROM _corrected_ror")
    logging.info(f"organization records whose rorId was replaced by another one of their pids: {corrected:,}")


def _load_name_keys(con: duckdb.DuckDBPyConnection) -> None:
    """Builds _organization_name_key (id, rorId, ror_confirmed, countryCode, name_key)."""
    con.execute("""CREATE OR REPLACE TEMP TABLE _organization_name_key AS
           SELECT o.id, o.rorId, r.rorId IS NOT NULL AS ror_confirmed, o.countryCode, name_key(o.legalName) AS name_key
           FROM organization o
           LEFT JOIN _ror_name r ON r.rorId = o.rorId AND r.name_key = name_key(o.legalName)""")
    unconfirmed = fetch_value(
        con, "SELECT count(*) FROM _organization_name_key WHERE rorId IS NOT NULL AND NOT ror_confirmed"
    )
    logging.info(f"organization records with a rorId that ROR does not list under their name: {unconfirmed:,}")


def _summarize_names(con: duckdb.DuckDBPyConnection) -> None:
    """Builds what the rules need to know about each name: _name, and _name_in_country for each of its countries."""
    con.execute("""CREATE OR REPLACE TEMP TABLE _name AS
           WITH listed_together AS (  -- by a project, both without a country and rorId
               SELECT DISTINCT name_key FROM (
                   SELECT k.name_key FROM relation r JOIN _organization_name_key k ON k.id = r.target
                   WHERE r.sourceType = 'project' AND r.targetType = 'organization'
                     AND k.countryCode IS NULL AND k.rorId IS NULL
                   GROUP BY k.name_key, r.source HAVING count(DISTINCT k.id) > 1)
           )
           SELECT name_key, count(DISTINCT countryCode) AS countries, max(countryCode) AS any_country,
                  count(DISTINCT rorId) AS rors,
                  CASE WHEN countries <= 1 AND rors <= 1 THEN max(rorId) FILTER (WHERE ror_confirmed) END AS only_ror,
                  name_key IN (SELECT name_key FROM listed_together) AS shares_project
           FROM _organization_name_key WHERE name_key IS NOT NULL GROUP BY name_key""")
    con.execute("""CREATE OR REPLACE TEMP TABLE _name_in_country AS
           SELECT name_key, countryCode, count(DISTINCT rorId) AS rors,
                  max(rorId) FILTER (WHERE ror_confirmed) AS confirmed_ror
           FROM _organization_name_key WHERE name_key IS NOT NULL AND countryCode IS NOT NULL
           GROUP BY name_key, countryCode""")


def _group_records(con: duckdb.DuckDBPyConnection) -> None:
    """Builds _organization_group (id, group_key, rule). A record that no rule applies to is a group on its own.
    "T.P.P." has the name key "t p p", so rule 5 also asks for three letters in a row."""
    con.execute(r"""CREATE OR REPLACE TEMP TABLE _organization_rule AS
           SELECT k.*, n.any_country, n.only_ror, c.confirmed_ror AS country_ror,
                  CASE WHEN k.ror_confirmed THEN 'same_ror'
                       WHEN k.name_key IS NULL THEN NULL
                       WHEN k.rorId IS NOT NULL THEN 'same_unconfirmed_ror'
                       WHEN n.countries = 1 AND n.rors <= 1 THEN 'only_country_of_name'
                       WHEN c.rors <= 1 THEN 'name_and_country'
                       WHEN k.countryCode IS NOT NULL THEN NULL
                       WHEN n.shares_project THEN 'shared_project'
                       WHEN n.countries = 0 AND n.rors <= 1
                            AND contains(k.name_key, ' ') AND regexp_matches(k.name_key, '\p{L}{3}') THEN 'name_only' END AS rule
           FROM _organization_name_key k
           LEFT JOIN _name n ON n.name_key = k.name_key
           LEFT JOIN _name_in_country c ON c.name_key = k.name_key AND c.countryCode = k.countryCode""")
    con.execute("""CREATE OR REPLACE TEMP TABLE _organization_group AS
           SELECT id, countryCode, rule,
                  CASE rule
                      WHEN 'same_ror' THEN rorId
                      WHEN 'same_unconfirmed_ror' THEN rorId || '|' || name_key
                      WHEN 'only_country_of_name' THEN coalesce(only_ror, name_key || '|' || any_country)
                      WHEN 'name_and_country' THEN coalesce(country_ror, name_key || '|' || countryCode)
                      WHEN 'shared_project' THEN coalesce(only_ror, name_key || '|')  -- '' instead of a country
                      WHEN 'name_only' THEN coalesce(only_ror, name_key || '|')
                      ELSE id::VARCHAR END AS group_key
           FROM _organization_rule""")


def _choose_kept_records(con: duckdb.DuckDBPyConnection) -> None:
    """Builds _organization_member (id, kept_id, position): every record of a group of two or more, the kept one at position 1."""
    con.execute("""CREATE OR REPLACE TEMP TABLE _organization_member AS
           WITH duplicate AS (
               SELECT id, group_key FROM _organization_group QUALIFY count(*) OVER (PARTITION BY group_key) > 1
           ), relation_count AS (
               SELECT target AS id, count(*) AS n FROM relation
               WHERE targetType = 'organization' AND target IN (SELECT id FROM duplicate) GROUP BY target
           )
           SELECT d.id, first_value(d.id) OVER best_first AS kept_id, row_number() OVER best_first AS position
           FROM duplicate d JOIN organization o ON o.id = d.id LEFT JOIN relation_count c ON c.id = d.id
           WINDOW best_first AS (PARTITION BY d.group_key
                                 ORDER BY o.rorId IS NULL, o.countryCode IS NULL, coalesce(c.n, 0) DESC, d.id)""")


def _count_merged_records(con: duckdb.DuckDBPyConnection) -> Dict[str, int]:
    counts = dict.fromkeys(RULE_NAMES, 0)
    # A name with only one country falls under rule 3 where the record or the kept one has no country, otherwise under rule 2.
    counts.update(con.execute("""SELECT CASE g.rule
                      WHEN 'same_unconfirmed_ror' THEN 'same_ror'
                      WHEN 'only_country_of_name' THEN
                          CASE WHEN g.countryCode IS NULL OR kept.countryCode IS NULL THEN 'name_without_country'
                               ELSE 'name_and_country' END
                      ELSE g.rule END AS merged_by, count(*)
           FROM _organization_member m
           JOIN _organization_group g ON g.id = m.id
           JOIN _organization_group kept ON kept.id = m.kept_id
           WHERE m.position > 1 GROUP BY merged_by""").fetchall())
    for rule, name in RULE_NAMES.items():
        logging.info(f"organization records merged, {name}: {counts[rule]:,}")
    return counts


def _collect_legal_names(con: duckdb.DuckDBPyConnection) -> None:
    """Builds _organization_legal_name (org_id, name, country). Cordis and core_v2 match names exactly, so they need the
    spelling of the merged records too, not only the one of the kept record."""
    con.execute("""CREATE OR REPLACE TEMP TABLE _organization_legal_name AS
           SELECT DISTINCT coalesce(m.kept_id, o.id) AS org_id, lower(trim(o.legalName)) AS name, o.countryCode AS country
           FROM organization o LEFT JOIN _organization_member m ON m.id = o.id
           WHERE o.legalName IS NOT NULL AND o.countryCode IS NOT NULL""")


def _repoint_relations(con: duckdb.DuckDBPyConnection) -> int:
    """Points relations at the kept records and returns how many rows collapsed. Organizations are only ever a target.
    Only the rows of merged organizations are compared with each other, all others are streamed through. Of several rows for the
    same pair a validated one wins, with its own provenance."""
    rows_before = fetch_value(con, "SELECT count(*) FROM relation")
    con.execute("""CREATE OR REPLACE TABLE _relation_repointed AS
           SELECT * FROM relation
           WHERE NOT (targetType = 'organization' AND target IN (SELECT id FROM _organization_member))""")
    con.execute("""INSERT INTO _relation_repointed
           SELECT r.* REPLACE (m.kept_id AS target)
           FROM relation r JOIN _organization_member m ON m.id = r.target
           WHERE r.targetType = 'organization'
           QUALIFY row_number() OVER (PARTITION BY r.source, r.sourceType, m.kept_id, r.relType
                                      ORDER BY r.validated DESC NULLS LAST, r.provenance) = 1""")
    con.execute("DROP TABLE relation")
    con.execute("ALTER TABLE _relation_repointed RENAME TO relation")
    collapsed = rows_before - fetch_value(con, "SELECT count(*) FROM relation")
    logging.info(f"relation rows collapsed because they became duplicates: {collapsed:,}")
    return collapsed


def _merge_records(con: duckdb.DuckDBPyConnection) -> None:
    """Fills the gaps of the kept records from the others, best record first, and deletes the others."""
    filled = ", ".join(f"any_value(o.{column} ORDER BY m.position) AS {column}" for column in FILLED_COLUMNS)
    con.execute(f"""CREATE OR REPLACE TEMP TABLE _merged_organization AS
           SELECT m.kept_id AS id, {filled},
                  flatten(list(list_append(coalesce(o.alternativeNames, []), o.legalName))) AS names,
                  list_sort(list_distinct(flatten(list(coalesce(o.pids, []))))) AS pids,
                  list(o.id ORDER BY o.id) FILTER (m.position > 1) AS mergedIds
           FROM _organization_member m JOIN organization o ON o.id = m.id
           GROUP BY m.kept_id""")
    # Not as a column DEFAULT: DuckDB 1.5 crashes on a list default once the table has more than a few thousand rows.
    con.execute("ALTER TABLE organization ADD COLUMN mergedIds UBIGINT[]")
    con.execute("UPDATE organization SET mergedIds = []")
    assignments = ", ".join(f"{column} = merged.{column}" for column in FILLED_COLUMNS)
    con.execute(f"""UPDATE organization o
           SET {assignments}, pids = merged.pids, mergedIds = merged.mergedIds,
               alternativeNames = list_sort(list_distinct(
                   list_filter(merged.names, lambda name: name IS DISTINCT FROM merged.legalName)))
           FROM _merged_organization merged WHERE o.id = merged.id""")
    con.execute("DELETE FROM organization WHERE id IN (SELECT id FROM _organization_member WHERE position > 1)")
