"""Select candidate DCH venues from works.

Rule:
  1. Venue = a normalised container name: lower-cased and sanitised.
  2. A venue is a candidate when its normalised name matches at least one INCLUDE term (grouped by concept below)
    and no EXCLUDE term.
  3. Size thresholds: at least --min-works works and at least --min-abstracts works with a non-empty abstract.

Outputs: keyword_candidate_venues.csv
"""

import argparse
from pathlib import Path

import duckdb

DATA_DIR = Path(__file__).resolve().parent / "data"
DEFAULT_DB = "/work/lu72hip/data/duckdb/core/core_v4_works_base.duckdb" # ToDo Use the config

# concept -> regex on the normalised venue name. Word starts (\b) keep e.g. 'agricultural' out of 'cultural'.
INCLUDE = {
    "heritage": r"\bheritage",
    "museum": r"\bmuse(um|ums|o|os|e|al|olog)|\bcurator",
    "archaeology": r"archa?eolog",
    "conservation": r"conservation (science|of (cultural|art|historic))|studies in conservation|\brestaur",
    "digital_humanities": r"digital humanit|humanities computing|humanities and arts computing|digital scholarship",
    "libraries_archives": r"digital librar|digital curation|digital archiv|\barchival|\barchivist|archives and records"
                          r"|digital preservation",
    "documentation_3d": r"photogrammetr",
    "cultural_objects": r"cultural (heritage|property|landscape)|palaeograph|paleograph",
}
# names that match an include term but are another field
EXCLUDE = (
    r"agricult|horticult|aquacult|silvicult|\bfood|biolog|ecolog|resources, conservation|\bsoil|\bwater|wildlife"
    r"|marine|forest|\bfish|\bbird|plant|animal|energy|medic|clinic|nurs|surg|health|natural history"
)


# ToDo Move to /sanitisation; maybe use in pipeline itself?
def norm_sql(col: str) -> str:
    """SQL expression normalising a container name (see rule 1 in the docstring)."""
    s = f"lower(trim({col}))"
    s = f"replace({s}, '&amp;', '&')"
    s = f"regexp_replace({s}, '\\(.*?\\)', ' ', 'g')"  # bracketed text, e.g. '(DH2023)'
    s = f"regexp_replace({s}, '\\bproceedings of (the )?', ' ', 'g')"
    s = f"regexp_replace({s}, '\\b(19|20)[0-9]{{2}}\\b', ' ', 'g')"  # years
    s = f"regexp_replace({s}, '\\b[0-9]+(st|nd|rd|th)?\\b', ' ', 'g')"  # ordinals, numbers
    s = f"regexp_replace({s}, '\\b(first|second|third|fourth|fifth)\\b', ' ', 'g')"
    s = f"regexp_replace({s}, '[^\\pL\\pN&]+', ' ', 'g')"  # punctuation -> space
    return f"trim(regexp_replace({s}, '\\s+', ' ', 'g'))"


def parse_args(argv=None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--min-works", type=int, default=20)
    ap.add_argument("--min-abstracts", type=int, default=10)
    ap.add_argument("--out", type=Path, default=DATA_DIR / "keyword_candidate_venues.csv")
    ap.add_argument("--threads", type=int, default=16)
    ap.add_argument("--memory-limit", default="40GB")
    return ap.parse_args(argv)


# ToDo /common
def connect(args: argparse.Namespace) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(args.db, read_only=True)
    con.execute(f"SET threads={args.threads}; SET memory_limit='{args.memory_limit}'")
    return con


def load_container_names(con: duckdb.DuckDBPyConnection) -> None:
    """Temp table `cn`: per raw container name its counts and normalised venue name (one scan of `work`)."""
    con.execute(
        """CREATE TEMP TABLE cname AS
           SELECT container.name AS cname,
                  coalesce(container.issnLinking, container.issnPrinted, container.issnOnline) AS issn,
                  count(*) AS works,
                  count(*) FILTER (len(descriptions) > 0) AS works_with_abstract,
                  min(year(publicationDate)) AS year_min, max(year(publicationDate)) AS year_max,
                  count(*) FILTER (year(publicationDate) < 2018) AS works_pre2018,
                  sum(citationCount) AS cites
           FROM work WHERE container.name IS NOT NULL GROUP BY ALL"""
    )
    con.execute(f"CREATE TEMP TABLE cn AS SELECT *, {norm_sql('cname')} AS venue_norm FROM cname")


def select_candidates(con: duckdb.DuckDBPyConnection, min_works: int, min_abstracts: int) -> None:
    """Temp table `cand`: venues that match a concept, no exclude term, and the size thresholds."""
    concept_list = "list_filter([" + ", ".join(
        f"CASE WHEN regexp_matches(venue_norm, '{rx}') THEN '{concept}' END" for concept, rx in INCLUDE.items()
    ) + "], x -> x IS NOT NULL)"
    con.execute(
        f"""CREATE TEMP TABLE cand AS
            SELECT venue_norm, {concept_list} AS concepts_l,
                   sum(works) AS works, sum(works_with_abstract) AS works_with_abstract,
                   min(year_min) AS year_min, max(year_max) AS year_max, sum(works_pre2018) AS works_pre2018,
                   round(sum(cites) / sum(works), 1) AS avg_citations,
                   arg_max(issn, works) FILTER (issn IS NOT NULL) AS issn,
                   string_agg(DISTINCT cname, ' | ') AS name_variants
            FROM cn
            WHERE venue_norm <> '' AND NOT regexp_matches(venue_norm, '{EXCLUDE}')
            GROUP BY venue_norm
            HAVING len(concepts_l) > 0 AND sum(works) >= {min_works}
               AND sum(works_with_abstract) >= {min_abstracts}"""
    )


def write_candidates(con: duckdb.DuckDBPyConnection, out: Path) -> None:
    con.sql(
        """SELECT venue_norm, array_to_string(concepts_l, ';') AS concepts, works, works_with_abstract,
                  year_min, year_max, works_pre2018, avg_citations, issn, name_variants
           FROM cand ORDER BY works DESC"""
    ).write_csv(str(out))

    print(con.sql("SELECT count(*) AS candidates, sum(works) AS works FROM cand"))
    print("candidates per concept (a venue can have several):")
    print(con.sql("SELECT concept, count(*) AS venues FROM (SELECT unnest(concepts_l) AS concept FROM cand) GROUP BY 1 ORDER BY 2 DESC"))
    print(f"wrote {out}")


def main(argv=None):
    args = parse_args(argv)
    con = connect(args)
    load_container_names(con)
    select_candidates(con, args.min_works, args.min_abstracts)
    write_candidates(con, args.out)


if __name__ == "__main__":
    main()
