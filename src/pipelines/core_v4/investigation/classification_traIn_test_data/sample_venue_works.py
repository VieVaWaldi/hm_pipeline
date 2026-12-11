"""Draw a venue-stratified sample of works for hand-labelling DCH train/test data (read-only).

Input: `venues.csv` next to this file, the curated list of candidate DCH venues. Each row has a
`name_regex` (DuckDB regexp, matched against lower(container.name)) and an optional `issn` (then the
container's issnOnline / issnPrinted / issnLinking must contain it). Only rows with include=true are sampled.

What it does:
  1. maps every distinct container name of the works DB to at most one venue (a name that matches two
     venues aborts the run: fix the regexes);
  2. per venue, draws up to --n works that have a title and a non-empty `descriptions` (the abstract),
     spread over publication years: works are ranked within (venue, year) by a seeded hash and taken
     round-robin over the years, so every year a venue has is represented before any year gets a second work;
  3. writes the samples and a venue coverage table.

Outputs (next to this file unless overridden):
  samples_n<N>_seed<S>.csv   venue_key, venue_name, stratum, substream, container_name, work_id, openaire_id,
                             doi, publication_date, title, descriptions (joined by blank lines), citation_count,
                             countries (';'-joined), label, label_note (empty, to fill in by hand)
  venue_coverage.csv         per venue: matched name variants, works, works with abstract, year range,
                             works per period (the population the sample was drawn from)

Note on time coverage: the core_v4 works DB holds 50M works trimmed from 218M: all project-linked works,
then org-only works newest first (cutoff 2018-04-30). Before 2018 a venue therefore only has its
project-linked works. Pre-2018 sampling would need openaire_staging_v4.duckdb (--db, same `work` schema).

Run (reads ~50M rows twice, a few minutes):
  .venv/bin/python src/pipelines/core_v4/investigation/classification_traIn_test_data/sample_venue_works.py --n 30
"""

import argparse
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
DEFAULT_DB = "/work/lu72hip/data/duckdb/core/core_v4_works_base.duckdb"


def build_venue_map(con: duckdb.DuckDBPyConnection, venues_csv: Path) -> None:
    """Create temp tables `venue` (included rows of venues.csv) and `name_map` (container name -> venue)."""
    con.execute(
        f"CREATE TEMP TABLE venue AS SELECT * FROM read_csv('{venues_csv}', header=true, all_varchar=true) "
        "WHERE lower(include) = 'true'"
    )
    con.execute(
        """CREATE TEMP TABLE cname AS
           SELECT container.name AS cname, container.issnOnline AS i1, container.issnPrinted AS i2,
                  container.issnLinking AS i3, count(*) AS n
           FROM work WHERE container.name IS NOT NULL GROUP BY ALL"""
    )
    con.execute(
        """CREATE TEMP TABLE name_map AS
           SELECT c.cname, c.i1, c.i2, c.i3, c.n, v.venue_key
           FROM cname c JOIN venue v
             ON regexp_matches(lower(trim(c.cname)), v.name_regex)
            AND (v.issn IS NULL OR v.issn IN (c.i1, c.i2, c.i3))"""
    )
    dup = con.sql(
        """SELECT cname, string_agg(venue_key, ', ') keys FROM name_map
           GROUP BY cname, i1, i2, i3 HAVING count(*) > 1"""
    ).fetchall()
    if dup:
        raise SystemExit(f"container names matching more than one venue (fix venues.csv): {dup[:20]}")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--n", type=int, default=30, help="works per venue (default 30)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--venues", type=Path, default=HERE / "venues.csv")
    ap.add_argument("--year-from", type=int, default=None)
    ap.add_argument("--year-to", type=int, default=None)
    ap.add_argument("--out-dir", type=Path, default=HERE)
    ap.add_argument("--threads", type=int, default=16)
    ap.add_argument("--memory-limit", default="40GB")
    args = ap.parse_args(argv)

    con = duckdb.connect(args.db, read_only=True)
    con.execute(f"SET threads={args.threads}; SET memory_limit='{args.memory_limit}'")
    build_venue_map(con, args.venues)

    year_filter = ""
    if args.year_from is not None:
        year_filter += f" AND year(w.publicationDate) >= {args.year_from}"
    if args.year_to is not None:
        year_filter += f" AND year(w.publicationDate) <= {args.year_to}"

    # the population: every work of an included venue (one scan of `work`)
    con.execute(
        f"""CREATE TEMP TABLE pop AS
            SELECT m.venue_key, w.container.name AS container_name, w.id, w.openaireId, w.publicationDate,
                   w.title, w.descriptions, w.citationCount, w.countries, w.pids,
                   (w.title IS NOT NULL AND len(list_filter(w.descriptions, d -> trim(d) <> '')) > 0) AS labelable
            FROM work w JOIN name_map m
              ON w.container.name = m.cname
             AND w.container.issnOnline IS NOT DISTINCT FROM m.i1
             AND w.container.issnPrinted IS NOT DISTINCT FROM m.i2
             AND w.container.issnLinking IS NOT DISTINCT FROM m.i3
            WHERE true {year_filter}"""
    )

    coverage = con.sql(
        """SELECT v.venue_key, v.venue_name, v.stratum, v.substream,
                  count(p.id) AS works, count(p.id) FILTER (p.labelable) AS works_with_abstract,
                  min(year(p.publicationDate)) AS year_min, max(year(p.publicationDate)) AS year_max,
                  count(p.id) FILTER (year(p.publicationDate) < 2010) AS y_pre2010,
                  count(p.id) FILTER (year(p.publicationDate) BETWEEN 2010 AND 2017) AS y_2010_2017,
                  count(p.id) FILTER (year(p.publicationDate) BETWEEN 2018 AND 2021) AS y_2018_2021,
                  count(p.id) FILTER (year(p.publicationDate) >= 2022) AS y_2022_plus,
                  (SELECT string_agg(DISTINCT m.cname, ' | ') FROM name_map m WHERE m.venue_key = v.venue_key) AS name_variants
           FROM venue v LEFT JOIN pop p USING (venue_key)
           GROUP BY ALL ORDER BY v.stratum, works DESC"""
    )
    cov_path = args.out_dir / "venue_coverage.csv"
    coverage.write_csv(str(cov_path))

    # round-robin over years: rank within (venue, year) by seeded hash, then order by that rank
    samples = con.sql(
        f"""WITH ranked AS (
              SELECT *, row_number() OVER (PARTITION BY venue_key, year(publicationDate)
                                           ORDER BY hash(id, {args.seed})) AS rank_in_year
              FROM pop WHERE labelable),
            picked AS (
              SELECT *, row_number() OVER (PARTITION BY venue_key
                                           ORDER BY rank_in_year, hash(year(publicationDate), {args.seed})) AS pick
              FROM ranked)
            SELECT v.venue_key, v.venue_name, v.stratum, v.substream, p.container_name,
                   CAST(p.id AS VARCHAR) AS work_id, p.openaireId AS openaire_id,
                   list_filter(p.pids, x -> lower(x.scheme) = 'doi')[1].value AS doi,
                   p.publicationDate AS publication_date, p.title,
                   array_to_string(list_filter(p.descriptions, d -> trim(d) <> ''), chr(10) || chr(10)) AS descriptions,
                   p.citationCount AS citation_count, array_to_string(p.countries, ';') AS countries,
                   NULL::VARCHAR AS label, NULL::VARCHAR AS label_note
            FROM picked p JOIN venue v USING (venue_key)
            WHERE p.pick <= {args.n}
            ORDER BY v.stratum, v.venue_key, p.publicationDate"""
    )
    out_path = args.out_dir / f"samples_n{args.n}_seed{args.seed}.csv"
    samples.write_csv(str(out_path))

    print(con.sql(f"SELECT count(*) AS rows, count(DISTINCT venue_key) AS venues FROM read_csv('{out_path}')"))
    print(con.sql(
        f"""SELECT venue_key, count(*) AS n, min(publication_date) AS date_min, max(publication_date) AS date_max,
                   count(DISTINCT year(publication_date)) AS n_years
            FROM read_csv('{out_path}') GROUP BY 1 ORDER BY 1"""
    ))
    print(f"wrote {out_path}\nwrote {cov_path}")


if __name__ == "__main__":
    main()
