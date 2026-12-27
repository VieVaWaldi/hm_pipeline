rule core_v4_dch:
    input:
        CORE_V4_PATHS["staging"],
        _core_v4_after_nllb,
        _core_v4_works_after_projects,
    output:
        temp(_core_v4_sentinel("dch")),
    params:
        args=_core_v4_args,
        untranslated=CORE_V4_UNTRANSLATED_FLAG,
    resources:
        slurm_partition="gpu-test",  # 12 h limit. A shard that times out resumes on rerun.
        gres="gpu:a100:1",
        constraint="a100_80gb",  # the batch size is tuned for 80 GB
        cpus_per_task=16,
        mem_mb=_core_v4_mem_mb(128000),
        runtime=720,
    log:
        _core_v4_log("dch"),
    shell:
        "python -m pipelines.core_v4.enrichment.dch_classification {params.args} {params.untranslated} "
        "&> {log} && touch {output}"
