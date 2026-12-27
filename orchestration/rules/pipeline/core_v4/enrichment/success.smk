# The sentinels are temp files and disappear once _SUCCESS exists, so only _SUCCESS says an enrichment is done.
# To redo one, force its _SUCCESS with the absolute path. Finished parquet parts are kept and the shards resume:
#   snakemake ... core_v4 --forcerun $PWD/<enrichment_dir>/<name>/<entity>/_SUCCESS
# Deleting _SUCCESS is not enough: Snakemake does nothing while the assembled duckdb is up to date.

from pipelines.core_v4.enrichment.success import write_success


def _core_v4_sentinels(wildcards):
    n = _core_v4_shards(wildcards.name, wildcards.entity)
    return [_core_v4_sentinel(wildcards.name, wildcards.entity, shard, n) for shard in range(n)]


rule core_v4_success:
    localrule: True
    wildcard_constraints:
        name="|".join([*CORE_V4_TEXT_ENRICHMENTS, "regions"]),  # geolocation writes its own _SUCCESS
    input:
        _core_v4_sentinels,
    output:
        _core_v4_success("{name}", "{entity}"),
    run:
        write_success(
            CORE_V4_PATHS["staging"],
            CORE_V4_PATHS["enrichment_dir"],
            wildcards.name,
            wildcards.entity,
            tier=None,
            shard_count=len(input),
        )
