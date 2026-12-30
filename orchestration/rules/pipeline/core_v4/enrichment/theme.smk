rule core_v4_theme:
    # Only reads the topics results, not the texts.
    input:
        lambda wildcards: _core_v4_success("topics", wildcards.entity),
        DUMP_PATHS["oa_topics"]["path_raw"],
        _core_v4_works_after_projects,
    output:
        temp(_core_v4_sentinel("theme")),
    params:
        args=_core_v4_args,
    resources:
        slurm_partition=CORE_V4_PARTITION,
        mem_mb=_core_v4_mem_mb(64000),
        runtime=480,
        cpus_per_task=4,
    log:
        _core_v4_log("theme"),
    shell:
        "JOB_MEM_MB={resources.mem_mb} python -m pipelines.core_v4.enrichment.theme {params.args} &> {log} && touch {output}"
