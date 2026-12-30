rule core_v4_assemble_projects:
    input:
        CORE_V4_PATHS["staging"],
        rules.load_oa_topics.output,
        _core_v4_all_success("project"),
        _core_v4_all_success("organization"),
    output:
        CORE_V4_PATHS["projects"],
    params:
        variant=CORE_V4_VARIANT,
        skip_flag=f"--skip {CORE_V4_ASSEMBLE_SKIP}" if CORE_V4_ASSEMBLE_SKIP else "",
    resources:
        # 3.9M synthetic projects took 14 s and 9 GB on a laptop. The runtime on Draco is an estimate.
        slurm_partition=CORE_V4_PARTITION,
        mem_mb=64000,
        cpus_per_task=16,
        runtime=120,
    log:
        str(LOGGING_PATH / f"core_v4_assemble_projects{CORE_V4_SUFFIX}.log"),
    shell:
        "python -m pipelines.core_v4.assemble --entity project --variant {params.variant} {params.skip_flag} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"


rule core_v4_assemble_works:
    input:
        CORE_V4_PATHS["staging"],
        [_core_v4_success(name, "work") for name in CORE_V4_ENRICHMENTS["work"] if name not in CORE_V4_OFF | CORE_V4_UNFINISHED],
    output:
        CORE_V4_PATHS["works"],
    params:
        variant=CORE_V4_VARIANT,
        skip_flag=f"--skip {CORE_V4_ASSEMBLE_SKIP}" if CORE_V4_ASSEMBLE_SKIP else "",
        unfinished_flag=f"--allow-unfinished {','.join(sorted(CORE_V4_UNFINISHED))}" if CORE_V4_UNFINISHED else "",
    resources:
        # Estimates from up to 40M synthetic works on a laptop. For 218M that is about 25 GB for the side outputs, plus up to
        # 25 GB for rows that wait to be written. The runtime is the one of the transformation, which writes the same 380 GB.
        slurm_partition=CORE_V4_PARTITION,
        mem_mb=128000,
        cpus_per_task=16,
        runtime=360,
    log:
        str(LOGGING_PATH / f"core_v4_assemble_works{CORE_V4_SUFFIX}.log"),
    shell:
        "python -m pipelines.core_v4.assemble --entity work --variant {params.variant} {params.skip_flag} "
        "{params.unfinished_flag} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"


rule core_v4_assemble_works_base:
    # All works without any work enrichment: the columns exist with empty defaults.
    # Ready right after the transformation. With the projects file it is enough to build the search index.
    input:
        CORE_V4_PATHS["staging"],
    output:
        CORE_V4_PATHS["works_base"],
    params:
        variant=CORE_V4_VARIANT,
        skip="language,topics,dch",
    resources:
        **CORE_V4_BIG_JOB,
        runtime=720,
    log:
        str(LOGGING_PATH / f"core_v4_assemble_works_base{CORE_V4_SUFFIX}.log"),
    shell:
        "python -m pipelines.core_v4.assemble --entity work --variant {params.variant} --skip {params.skip} "
        "--out {output} --mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"
