"""Draw a sample of works from keyword candidate venues.

Input: `data/keyword_candidate_venues.csv` from strate_venues_select_candidates.py.

Rule:
  1. A venue's stratum is the first concept in CONCEPT_PRIORITY that its name matched.
  2. Eligible works have a title, a publication date and an abstract of at least --min-abstract-chars.
  3. Per concept, --n works are drawn round-robin over publication years; within a year the venues take
     turns; within a venue the order is a seeded hash.

Outputs (in data/ unless overridden):
  samples_concept_n<N>_seed<S>.csv
  concept_coverage.csv
"""

import argparse
from pathlib import Path

import duckdb

DATA_DIR = Path(__file__).resolve().parent / "data"
# ToDo Use the config
DEFAULT_DB = "/work/lu72hip/data/duckdb/core/core_v4_works_base.duckdb"

# most to least specific to DCH
CONCEPT_PRIORITY = [
    "digital_humanities", "heritage", "cultural_objects", "conservation",
    "museum", "libraries_archives", "documentation_3d", "archaeology",
]


def parse_args(argv=None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--n", type=int, default=125, help="works per concept (default 125)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--candidates", type=Path, default=DATA_DIR / "keyword_candidate_venues.csv")
    ap.add_argument("--min-abstract-chars", type=int, default=200)
    ap.add_argument("--year-from", type=int, default=None)
    ap.add_argument("--year-to", type=int, default=None)
    ap.add_argument("--out-dir", type=Path, default=DATA_DIR)
    ap.add_argument("--threads", type=int, default=16)
    ap.add_argument("--memory-limit", default="40GB")
    return ap.parse_args(argv)


# ToDo /common
def connect(args: argparse.Namespace) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(args.db, read_only=True)
    con.execute(f"SET threads={args.threads}; SET memory_limit='{args.memory_limit}'")
    return con


def build_name_map(con: duckdb.DuckDBPyConnection, candidates_csv: Path) -> None:
    """Temp table `name_map`: raw container name -> venue and concept."""
    order = ", ".join(f"'{c}'" for c in CONCEPT_PRIORITY)
    con.execute(
        f"""CREATE TEMP TABLE name_map AS
            SELECT unnest(string_split(name_variants, ' | ')) AS cname, venue_norm AS venue,
                   list_filter([{order}], c -> list_contains(string_split(concepts, ';'), c))[1] AS stratum
            FROM read_csv('{candidates_csv}', header=true, all_varchar=true)"""
    )


def load_eligible_works(con: duckdb.DuckDBPyConnection, min_abstract_chars: int,
                        year_from: int | None, year_to: int | None) -> None:
    """Temp table `pop`: every eligible work of a candidate venue (one scan of `work`)."""
    year_filter = ""
    if year_from is not None:
        year_filter += f" AND year(w.publicationDate) >= {year_from}"
    if year_to is not None:
        year_filter += f" AND year(w.publicationDate) <= {year_to}"
    con.execute(
        f"""CREATE TEMP TABLE pop AS
            SELECT * FROM (
              SELECT m.stratum, m.venue, w.container.name AS container_name, w.id, w.openaireId,
                     w.publicationDate, year(w.publicationDate) AS year, w.title,
                     array_to_string(list_filter(w.descriptions, d -> trim(d) <> ''), chr(10) || chr(10)) AS descriptions,
                     w.citationCount, w.countries, w.pids
              FROM work w JOIN name_map m ON w.container.name = m.cname
              WHERE w.title IS NOT NULL AND w.publicationDate IS NOT NULL {year_filter})
            WHERE length(descriptions) >= {min_abstract_chars}"""
    )


def write_coverage(con: duckdb.DuckDBPyConnection, out_dir: Path) -> None:
    """Eligible works per concept and year, the population the sample is drawn from."""
    path = out_dir / "concept_coverage.csv"
    con.sql(
        """SELECT stratum, year, count(*) AS works, count(DISTINCT venue) AS venues
           FROM pop GROUP BY 1, 2 ORDER BY 1, 2"""
    ).write_csv(str(path))
    print(f"wrote {path}")


def draw_samples(con: duckdb.DuckDBPyConnection, n: int, seed: int) -> duckdb.DuckDBPyRelation:
    """Per concept: round-robin over years, within a year over venues, within a venue by seeded hash."""
    return con.sql(
        f"""WITH in_venue AS (
              SELECT *, row_number() OVER (PARTITION BY stratum, year, venue
                                           ORDER BY hash(id, {seed})) AS venue_rank
              FROM pop),
            in_year AS (
              SELECT *, row_number() OVER (PARTITION BY stratum, year
                                           ORDER BY venue_rank, hash(venue, {seed})) AS year_rank
              FROM in_venue),
            picked AS (
              SELECT *, row_number() OVER (PARTITION BY stratum
                                           ORDER BY year_rank, hash(year, {seed})) AS pick
              FROM in_year)
            SELECT stratum, venue, container_name, CAST(id AS VARCHAR) AS work_id, openaireId AS openaire_id,
                   list_filter(pids, x -> lower(x.scheme) = 'doi')[1].value AS doi,
                   publicationDate AS publication_date, title, descriptions, citationCount AS citation_count,
                   array_to_string(countries, ';') AS countries,
                   NULL::VARCHAR AS label, NULL::VARCHAR AS label_note
            FROM picked WHERE pick <= {n}
            ORDER BY stratum, publication_date, work_id"""
    )


def write_samples(samples: duckdb.DuckDBPyRelation, path: Path) -> None:
    samples.write_csv(str(path))
    print(samples.aggregate("stratum, count(*) AS n, count(DISTINCT venue) AS venues, "
                            "count(DISTINCT year(publication_date)) AS n_years", "stratum").order("stratum"))
    print(f"wrote {path}")


def main(argv=None):
    args = parse_args(argv)
    con = connect(args)
    build_name_map(con, args.candidates)
    load_eligible_works(con, args.min_abstract_chars, args.year_from, args.year_to)
    write_coverage(con, args.out_dir)
    samples = draw_samples(con, args.n, args.seed)
    write_samples(samples, args.out_dir / f"samples_concept_n{args.n}_seed{args.seed}.csv")


if __name__ == "__main__":
    main()
