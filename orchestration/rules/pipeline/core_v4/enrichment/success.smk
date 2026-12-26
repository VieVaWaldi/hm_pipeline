# The sentinels are temp files and disappear once _SUCCESS exists, so only _SUCCESS says an enrichment is done.
# To redo one, force its _SUCCESS with the absolute path. Finished parquet parts are kept and the shards resume:
#   snakemake ... core_v4 --forcerun $PWD/<enrichment_dir>/<name>/<entity>/_SUCCESS
# Deleting _SUCCESS is not enough: Snakemake does nothing while the assembled duckdb is up to date.

from pipelines.core_v4.enrichment.success import write_success


def _core_v4_sentinels(name, unit):
    n = _core_v4_shards(name, unit)
    return [_core_v4_sentinel(name, unit, shard, n) for shard in range(n)]


def _core_v4_write_success(name, unit):
    entity, tier = _core_v4_split_unit(unit)
    shards = _core_v4_shards(name, unit)
    write_success(CORE_V4_PATHS["staging"], CORE_V4_PATHS["enrichment_dir"], name, entity, tier, shards)


def _core_v4_success_input(wildcards):
    if wildcards.entity == "work":
        return [*_core_v4_sentinels(wildcards.name, "work-t1"), _core_v4_success(wildcards.name, "work-t0")]
    return _core_v4_sentinels(wildcards.name, wildcards.entity)


rule core_v4_success:
    localrule: True
    wildcard_constraints:
        name="|".join([*CORE_V4_TEXT_ENRICHMENTS, "regions"]),  # geolocation writes its own _SUCCESS
        entity="project|work|organization",
    input:
        _core_v4_success_input,
    output:
        f"{CORE_V4_PATHS['enrichment_dir']}/{{name}}/{{entity}}/_SUCCESS",
    run:
        _core_v4_write_success(wildcards.name, "work-t1" if wildcards.entity == "work" else wildcards.entity)


rule core_v4_success_tier0:
    localrule: True
    input:
        lambda wildcards: _core_v4_sentinels(wildcards.name, "work-t0"),
    output:
        f"{CORE_V4_PATHS['enrichment_dir']}/{{name}}/work/_SUCCESS.tier0",
    run:
        _core_v4_write_success(wildcards.name, "work-t0")
