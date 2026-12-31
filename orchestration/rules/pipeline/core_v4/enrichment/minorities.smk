rule core_v4_minorities:
    wildcard_constraints:
        entity="project",
    input:
        CORE_V4_PATHS["staging"],
        rules.load_minorities.output,
        _core_v4_after_nllb,
    output:
        temp(_core_v4_sentinel("minorities")),
    params:
        args=_core_v4_args,
        untranslated=CORE_V4_UNTRANSLATED_FLAG,
    resources:
        slurm_partition=CORE_V4_PARTITION,
        mem_mb=128000,
        runtime=1440,
        cpus_per_task=16,
    log:
        _core_v4_log("minorities"),
    shell:
        "JOB_MEM_MB={resources.mem_mb} python -m pipelines.core_v4.enrichment.minorities {params.args} {params.untranslated} "
        "--workers {resources.cpus_per_task} &> {log} && touch {output}"
