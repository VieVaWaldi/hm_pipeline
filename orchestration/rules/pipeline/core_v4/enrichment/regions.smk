rule core_v4_regions:
    input:
        CORE_V4_PATHS["staging"],
    output:
        temp(_core_v4_sentinel("regions", entity="organization")),
    params:
        variant=CORE_V4_VARIANT,
    resources:
        slurm_partition=CORE_V4_PARTITION,
        mem_mb=16000,
        runtime=120,
        cpus_per_task=4,
    log:
        _core_v4_log("regions", entity="organization"),
    shell:
        "JOB_MEM_MB={resources.mem_mb} python -m pipelines.core_v4.enrichment.regions --variant {params.variant} "
        "--shard {wildcards.shard}/{wildcards.n} &> {log} && touch {output}"
