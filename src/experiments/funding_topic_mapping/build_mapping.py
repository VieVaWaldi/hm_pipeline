"""Maps the funding opportunities in funding_opps_raw.json to OpenAlex topics (top-k, not just
top-1) using the same TF-IDF model core_v4 uses for projects, then for each predicted topic pulls
a handful of the latest matching projects from the local serving-export Parquet — so we can
eyeball, per funding opportunity, "did this get sensible topics, and do the connected projects
make sense?" (the qualitative review step in README.md).

Three text variants per opportunity (see README.md for why): `title_scope`, `title_scope_outcome_impact`,
`all`. Writes mapping_result.json next to this file.

Usage:
    uv run python -m experiments.funding_topic_mapping.build_mapping
"""

import json
import logging
from pathlib import Path
from typing import Dict, List

import duckdb
import pandas as pd

from common.config.dumps import get_dumps_paths
from common.config.pipelines import get_pipeline_paths
from common.file_handling.path_utils import get_project_root_path
from enrichment.topic_modelling.classifier import TfidfTopicClassifier

HERE = Path(__file__).parent
RAW_PATH = HERE / "funding_opps_raw.json"
OUT_PATH = HERE / "mapping_result.json"

# Mirrors pipelines.core_v4.enrichment.topic_modelling.model_path(enrichment_dir) — not imported
# from there to avoid pulling in that module's duckdb-staging-pipeline import chain for one path.
PROJECTS_GLOB = get_project_root_path() / "data" / "serving_export" / "projects" / "*.parquet"

VARIANT_NAMES = ["title_scope", "title_scope_outcome_impact", "all"]
TOP_K = 5
SAMPLE_PROJECTS_PER_TOPIC = 5


def build_variants(opp: dict) -> Dict[str, str]:
    title = opp.get("title") or ""
    scope = opp.get("scope") or ""
    outcome = opp.get("expected_outcome") or ""
    impact = opp.get("expected_impact") or ""
    full_text = opp.get("full_text") or ""
    destination = opp.get("destination_description") or ""
    keywords = " ".join(opp.get("keywords") or [])
    return {
        "title_scope": " ".join(filter(None, [title, scope])),
        "title_scope_outcome_impact": " ".join(filter(None, [title, scope, outcome, impact])),
        "all": " ".join(filter(None, [title, full_text, destination, keywords])),
    }


def load_classifier() -> TfidfTopicClassifier:
    enrichment_dir = get_pipeline_paths()["core_v4_limit"]["path_enrichment_dir_limit"]
    model_path = Path(enrichment_dir) / "topics" / "tfidf_model.pkl"
    return TfidfTopicClassifier.load(model_path)


def load_topic_names() -> Dict[int, str]:
    topics_csv = get_dumps_paths()["oa_topics"]["path_raw"]
    df = pd.read_csv(topics_csv)
    return dict(zip(df["topic_id"], df["topic_name"]))


def latest_projects_for_topic(con: duckdb.DuckDBPyConnection, topic_id: int, limit: int) -> List[dict]:
    rows = con.execute(
        f"""
        SELECT id, title, year
        FROM read_parquet('{PROJECTS_GLOB.as_posix()}')
        WHERE topic_id = ?
        ORDER BY year DESC NULLS LAST
        LIMIT ?
        """,
        [topic_id, limit],
    ).fetchall()
    return [{"id": r[0], "title": r[1], "year": r[2]} for r in rows]


def build_mapping(
    opps: List[dict],
    classifier: TfidfTopicClassifier,
    topic_names: Dict[int, str],
    con: duckdb.DuckDBPyConnection,
    k: int = TOP_K,
    sample_projects: int = SAMPLE_PROJECTS_PER_TOPIC,
) -> List[dict]:
    texts_by_variant = {v: [] for v in VARIANT_NAMES}
    for opp in opps:
        variants = build_variants(opp)
        for v in VARIANT_NAMES:
            texts_by_variant[v].append(variants[v])

    predictions_by_variant = {v: classifier.classify_batch_topk(texts_by_variant[v], k=k) for v in VARIANT_NAMES}

    results = []
    for i, opp in enumerate(opps):
        entry = {
            "identifier": opp.get("identifier"),
            "call_identifier": opp.get("call_identifier"),
            "title": opp.get("title"),
            "url": opp.get("url"),
            "variants": {},
        }
        for v in VARIANT_NAMES:
            entry["variants"][v] = [
                {
                    "topic_id": p.topic_id,
                    "topic_name": topic_names.get(p.topic_id),
                    "score": round(p.score, 4),
                    "sample_projects": latest_projects_for_topic(con, p.topic_id, sample_projects),
                }
                for p in predictions_by_variant[v][i]
            ]
        results.append(entry)
    return results


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    opps = json.loads(RAW_PATH.read_text())
    classifier = load_classifier()
    topic_names = load_topic_names()
    con = duckdb.connect()
    try:
        results = build_mapping(opps, classifier, topic_names, con)
    finally:
        con.close()
    OUT_PATH.write_text(json.dumps(results, indent=2, ensure_ascii=False))
    logging.info(f"Wrote {len(results)} mapped funding opportunities to {OUT_PATH}")


if __name__ == "__main__":
    main()
