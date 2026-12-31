rule core_v4_assemble_projects:
    input:
        CORE_V4_PATHS["staging"],
        rules.load_oa_topics.output,
        _core_v4_all_success("project"),
        _core_v4_all_success("organization"),
    output:
        CORE_V4_PATHS["projects"],
    params:
        limit_flag="--limit" if CORE_V4_LIMIT else "",
        skip_flag=f"--skip {CORE_V4_ASSEMBLE_SKIP}" if CORE_V4_ASSEMBLE_SKIP else "",
    resources:
        slurm_partition=CORE_V4_PARTITION,
        mem_mb=64000,
        cpus_per_task=16,
        runtime=120,
    log:
        str(LOGGING_PATH / f"core_v4_assemble_projects{CORE_V4_SUFFIX}.log"),
    shell:
        "python -m pipelines.core_v4.assemble --entity project {params.limit_flag} {params.skip_flag} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"


rule core_v4_assemble_works:
    input:
        CORE_V4_PATHS["staging"],
        _core_v4_all_success("work"),
    output:
        CORE_V4_PATHS["works"],
    params:
        limit_flag="--limit" if CORE_V4_LIMIT else "",
        skip_flag=f"--skip {CORE_V4_ASSEMBLE_SKIP}" if CORE_V4_ASSEMBLE_SKIP else "",
    resources:
        # 218M works need about 50 GB: 25 GB for the side outputs and 25 GB for rows that wait to be written.
        **CORE_V4_BIG_JOB,
        runtime=720,
    log:
        str(LOGGING_PATH / f"core_v4_assemble_works{CORE_V4_SUFFIX}.log"),
    shell:
        "python -m pipelines.core_v4.assemble --entity work {params.limit_flag} {params.skip_flag} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"


rule core_v4_assemble_works_base:
    # All works without any work enrichment: the columns exist with empty defaults.
    # Ready right after the transformation. With the projects file it is enough to build the search index.
    input:
        CORE_V4_PATHS["staging"],
    output:
        CORE_V4_PATHS["works_base"],
    params:
        limit_flag="--limit" if CORE_V4_LIMIT else "",
        skip="language,topics,dch",
    resources:
        **CORE_V4_BIG_JOB,
        runtime=720,
    log:
        str(LOGGING_PATH / f"core_v4_assemble_works_base{CORE_V4_SUFFIX}.log"),
    shell:
        "python -m pipelines.core_v4.assemble --entity work {params.limit_flag} --skip {params.skip} "
        "--out {output} --mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"
