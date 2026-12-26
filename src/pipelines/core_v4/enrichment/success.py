"""Writes the completion marker of an enrichment once all its shards have finished."""

import sys
import time

from pipelines.core_v4.enrichment.fingerprint import staging_stamp
from pipelines.core_v4.enrichment.side_outputs import Shard, SideOutput
from pipelines.core_v4.enrichment.text_sources import open_staging

# Outputs written next to the main one. Assemble checks their marker too.
COMPANIONS = {"nllb": ["nllb/seen"], "minorities": ["minorities/seen"]}


def write_success(staging, enrichment_dir, name, entity, tier, shard_count):
    # The marker must be newer than the last shard sentinel, or Snakemake aborts with a "clock skew" error.
    # /work only stores whole seconds, so wait until the next second has started.
    time.sleep(1.5)

    con = open_staging(staging)
    try:
        stamp = staging_stamp(con, entity, tier)
    finally:
        con.close()

    for output in [name, *COMPANIONS.get(name, [])]:
        shards = [SideOutput(enrichment_dir, output, entity, Shard(i, shard_count), tier=tier) for i in range(shard_count)]
        directory = shards[0].dir
        if not directory.is_dir():
            raise FileNotFoundError(f"{directory} does not exist: the {output} shards wrote nothing")
        leftovers = list(directory.glob("*.tmp"))
        if leftovers:
            raise RuntimeError(f"{directory} has torn tmp files {leftovers[:3]}: rerun the shard")
        for i, shard in enumerate(shards):
            if not any(directory.glob(f"part-{shard.tag}{i:03d}-*.parquet")):
                print(f"WARNING {directory}: shard {i}/{shard_count} (tier {tier}) wrote no rows", file=sys.stderr)
            shard.finish(stamp)
        if not shards[0].is_complete(tier):
            raise RuntimeError(f"{directory}: no completion marker after finishing all {shard_count} shards")
