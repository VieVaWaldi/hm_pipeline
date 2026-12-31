"""
Flags every core_v4 enrichment CLI shares, and the path resolution behind them.

    --db PATH             staging duckdb (read-only); default from config/pipelines.yaml
    --limit               use the core_v4_limit paths (dev sample)
    --enrichment-dir DIR  side-output root; default from config/pipelines.yaml
    --test N              dry run on N rows: computes and logs results, writes nothing
    --shard I/N           only ids with id % N == I (parallel nodes)
    --entity              project | work | both   (default: both)
    --allow-untranslated  (text enrichments) use original text when NLLB is not complete
"""

import argparse
from dataclasses import dataclass
from typing import Dict, List, Optional

from common.config.pipelines import get_pipeline_paths
from pipelines.core_v4.enrichment.side_outputs import Shard, add_shard_arg


def add_common_args(parser: argparse.ArgumentParser, *, text: bool = True, entities: bool = True) -> None:
    parser.add_argument("--db", default=None, help="staging duckdb, opened read-only (default: config path_duck_staging)")
    parser.add_argument("--limit", action="store_true", help="use the core_v4_limit paths (dev sample)")
    parser.add_argument("--enrichment-dir", default=None, help="side-output root (default: config path_enrichment_dir)")
    parser.add_argument("--test", type=int, default=None, metavar="N", help="dry run on N rows, no writes")
    add_shard_arg(parser)
    if entities:
        parser.add_argument("--entity", choices=["project", "work", "both"], default="both")
    if text:
        parser.add_argument(
            "--allow-untranslated",
            action="store_true",
            help="use the original text for fields NLLB has not (completely) translated",
        )


@dataclass
class Resolved:
    db: str
    enrichment_dir: str
    cache_dir: str
    shard: Shard
    test_rows: Optional[int]  # --test N: dry run on N rows, None is a normal run
    entities: List[str]


def config_paths(limit: bool) -> Dict[str, str]:
    """The core_v4 or core_v4_limit block of config/pipelines.yaml, both with the key names of core_v4."""
    block = get_pipeline_paths()["core_v4_limit" if limit else "core_v4"]
    return {key.removesuffix("_limit"): path for key, path in block.root.items()}


def resolve(args: argparse.Namespace) -> Resolved:
    paths = config_paths(args.limit)
    entity = getattr(args, "entity", "both")
    return Resolved(
        db=args.db or paths["path_duck_staging"],
        enrichment_dir=args.enrichment_dir or paths["path_enrichment_dir"],
        cache_dir=paths["path_cache_dir"],
        shard=Shard.parse(args.shard),
        test_rows=args.test,
        entities=["project", "work"] if entity == "both" else [entity],
    )
