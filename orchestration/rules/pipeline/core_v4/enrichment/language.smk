rule core_v4_language:
    # Works only, straight after the transformation: it needs neither the projects nor a translation.
    # Compute nodes have no internet. Download the language model once on the login node:
    #   uv run python -m enrichment.nllb_translator.download --lid-only
    input:
        CORE_V4_PATHS["staging"],
    output:
        temp(_core_v4_sentinel("language", entity="work")),
    params:
        variant=CORE_V4_VARIANT,
    resources:
        slurm_partition=CORE_V4_PARTITION,
        # Memory and runtime are an estimate, no shard has been measured yet.
        mem_mb=100000,
        runtime=240,
        cpus_per_task=32,
    log:
        _core_v4_log("language", entity="work"),
    shell:
        "JOB_MEM_MB={resources.mem_mb} python -m pipelines.core_v4.enrichment.language --variant {params.variant} "
        "--shard {wildcards.shard}/{wildcards.n} --workers {resources.cpus_per_task} &> {log} && touch {output}"
