rule core_v4_english_works:
    # Copies the English texts out of the staging, so that no dch or topics job has to read it.
    input:
        CORE_V4_PATHS["staging"],
        _core_v4_success("language", "work"),
    output:
        _core_v4_success("english_works", "work"),
    params:
        variant=CORE_V4_VARIANT,
        files=CORE_V4_ENGLISH_FILES,
    resources:
        slurm_partition=CORE_V4_PARTITION,
        # Memory and runtime are an estimate, not measured yet.
        mem_mb=200000,
        runtime=360,
        cpus_per_task=32,
    log:
        str(LOGGING_PATH / f"core_v4_english_works{CORE_V4_SUFFIX}.log"),
    shell:
        "JOB_MEM_MB={resources.mem_mb} python -m pipelines.core_v4.enrichment.english_works --variant {params.variant} --files {params.files} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"
