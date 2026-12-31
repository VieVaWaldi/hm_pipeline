"""
Which projects and works mention a minority group:
    <enrichment_dir>/minorities/<entity>/part-<shard>-000000.parquet     (id, minority_qid), only rows with a match

  projects: all, from the staging, with the NLLB translation where there is one. --shard I/N takes the ids with id % N == I.
  works:    only the English ones, from the files of english_works.py. --shard I/N takes file I of the N files.
Matching is cheap, so nothing resumes: a run starts over and replaces the file of its shard.

Usage:
    uv run python -m pipelines.core_v4.enrichment.minorities --entity work --shard 0/60
    uv run python -m pipelines.core_v4.enrichment.minorities --test 5000      # dry run, no writes
    uv run python -m pipelines.core_v4.enrichment.minorities --limit --review 20      # also writes a sample to check by hand
"""

import argparse
import csv
import logging
from collections import Counter, deque
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, NamedTuple, Optional

import pyarrow as pa

from common.config.dumps import get_dumps_paths
from common.log.logger import setup_logging
from enrichment.minority_matching.matcher import MinorityMatcher, load_groups_from_duckdb, load_rules, normalize
from pipelines.core_v4.enrichment.cli import add_common_args, resolve
from pipelines.core_v4.enrichment.english_works import english_batches
from pipelines.core_v4.enrichment.fingerprint import Stamp, staging_stamp
from pipelines.core_v4.enrichment.side_outputs import Shard, SideOutput
from pipelines.core_v4.enrichment.text_sources import open_staging, text_batches

# No acronym, it is too short, and no container: "Jewish Quarterly" would tag every article of that journal.
FIELDS = {
    "project": ["title", "summary", "keywords", "subjects"],
    "work": ["title", "description", "subjects"],
}
SOURCE_DIR = Path(__file__).resolve().parents[3] / "sources" / "dumps" / "minorities"
BATCH_ROWS = 5_000
SNIPPET_CONTEXT = 60


class Hit(NamedTuple):
    id: int
    qids: List[str]
    snippets: Dict[str, str]  # keyword -> where it is in the text


# ---- matching in worker processes ----------------------------------------------------------
_matcher: Optional[MinorityMatcher] = None


def _init_worker(matcher: MinorityMatcher) -> None:
    global _matcher
    _matcher = matcher


def _match_batch(ids: List[int], texts: List[str]) -> List[Hit]:
    hits = []
    for id_, text in zip(ids, texts):
        matches = _matcher.find(text)
        if matches:
            norm = normalize(text, lower=False)
            qids = sorted({qid for m in matches for qid in m.qids})
            hits.append(Hit(id_, qids, {m.keyword: _snippet(norm, m.start, m.end) for m in matches}))
    return hits


def _snippet(text: str, start: int, end: int) -> str:
    before, after = text[max(0, start - SNIPPET_CONTEXT) : start], text[end : end + SNIPPET_CONTEXT]
    return f"{before}[[{text[start:end]}]]{after}"


def _find_hits(batches: Iterable[pa.RecordBatch], matcher: MinorityMatcher, workers: int) -> Iterator[Hit]:
    with ProcessPoolExecutor(workers, initializer=_init_worker, initargs=(matcher,)) as pool:
        pending, rows = deque(), 0
        for batch in batches:
            rows += batch.num_rows
            pending.append(pool.submit(_match_batch, batch.column("id").to_pylist(), batch.column("full_text").to_pylist()))
            if len(pending) >= 2 * workers:  # else all texts would wait in memory
                yield from pending.popleft().result()
        for future in pending:
            yield from future.result()
    logging.info(f"searched {rows:,} rows")


# ---- run -----------------------------------------------------------------------------------
def run_projects(
    con,
    matcher: MinorityMatcher,
    enrichment_dir,
    *,
    shard: Shard = Shard(),
    test_rows: Optional[int] = None,
    allow_untranslated: bool = False,
    workers: int = 4,
    review: int = 0,
) -> int:
    """Tags this shard's projects, from the translated texts of the staging."""
    out = SideOutput(enrichment_dir, "minorities", "project", shard=shard)
    batches = text_batches(
        con, "project", FIELDS["project"], batch_size=BATCH_ROWS, enrichment_dir=enrichment_dir,
        allow_untranslated=allow_untranslated, shard=shard, limit=test_rows,
    )
    return _tag(batches, staging_stamp(con, "project"), matcher, out, workers=workers, review=review, dry_run=test_rows is not None)


def run_works(
    matcher: MinorityMatcher,
    enrichment_dir,
    *,
    shard: Shard = Shard(),
    test_rows: Optional[int] = None,
    workers: int = 4,
    review: int = 0,
) -> int:
    """Tags one file of English works. Never opens the staging."""
    out = SideOutput(enrichment_dir, "minorities", "work", shard=shard)
    batches, stamp = english_batches(
        enrichment_dir, out, FIELDS["work"], batch_size=BATCH_ROWS, test_rows=test_rows, resume=False
    )
    return _tag(batches, stamp, matcher, out, workers=workers, review=review, dry_run=test_rows is not None)


def _tag(
    batches: Iterable[pa.RecordBatch], stamp: Stamp, matcher: MinorityMatcher, out: SideOutput, *, workers: int, review: int, dry_run: bool
) -> int:
    """Returns the number of rows with a match. They are few, so they are kept in memory and written at the end."""
    if not dry_run:
        out.begin(reset=True)
    hits = list(_find_hits(batches, matcher, workers))
    _log_hits(hits, out)
    if not dry_run:
        out.write(pa.table({"id": pa.array([h.id for h in hits], pa.uint64()), "minority_qid": [h.qids for h in hits]}))
        if review:
            _write_review(hits, review, out.dir / f"review-{out.shard.index}.csv")
        out.finish(stamp)
    return len(hits)


def _log_hits(hits: List[Hit], out: SideOutput) -> None:
    keywords = Counter(keyword for h in hits for keyword in h.snippets)
    logging.info(f"[{out.entity}] shard {out.shard}: {len(hits):,} rows with a match, most frequent keywords: {keywords.most_common(20)}")


def _write_review(hits: List[Hit], per_keyword: int, path: Path) -> None:
    """Up to `per_keyword` snippets of each keyword. The column `correct` is filled in by hand."""
    written = Counter()
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["keyword", "id", "snippet", "correct"])
        for hit in hits:
            for keyword, snippet in hit.snippets.items():
                if written[keyword] < per_keyword:
                    writer.writerow([keyword, hit.id, snippet, ""])
                    written[keyword] += 1
    logging.info(f"sample to check: {path}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_common_args(parser)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--review", type=int, default=0, metavar="N", help="also write N snippets per keyword to review-<shard>.csv")
    args = parser.parse_args()
    r = resolve(args)
    setup_logging("minorities", "core_v4_enrichment")

    groups = load_groups_from_duckdb(
        get_dumps_paths()["minorities"]["path_duck"],
        SOURCE_DIR / "manual_term_overrides.csv",
        SOURCE_DIR / "titular_majority_overrides.csv",
    )
    matcher = MinorityMatcher(groups, load_rules())
    logging.info(f"{len(groups)} groups, {len(matcher.keyword_qids)} keywords")
    options = dict(shard=r.shard, test_rows=r.test_rows, workers=args.workers, review=args.review)
    if "project" in r.entities:
        with open_staging(r.db) as con:
            run_projects(con, matcher, r.enrichment_dir, allow_untranslated=args.allow_untranslated, **options)
    if "work" in r.entities:
        run_works(matcher, r.enrichment_dir, **options)


if __name__ == "__main__":
    main()
