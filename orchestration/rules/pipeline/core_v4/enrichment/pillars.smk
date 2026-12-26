rule core_v4_pillars:
    input:
        CORE_V4_PATHS["staging"],
        _core_v4_after_nllb,
        _core_v4_gate("pillars"),
    output:
        temp(_core_v4_sentinel("pillars")),
    params:
        args=_core_v4_args,
        untranslated=CORE_V4_UNTRANSLATED_FLAG,
    resources:
        slurm_partition=CORE_V4_PARTITION,
        mem_mb=_core_v4_mem_mb(96000),  # 32 GB was OOM-killed on work-t0
        runtime=720,
        cpus_per_task=4,
    log:
        _core_v4_log("pillars"),
    shell:
        "python -m pipelines.core_v4.enrichment.pillars {params.args} {params.untranslated} &> {log} && touch {output}"
