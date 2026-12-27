rule core_v4_transformation:
    input:
        rules.stage_openaire_dump_v4.output,
        rules.load_ror_dump.output,
        "data/checkpoints/loading/cordis_full_projects_no_pdfs/mtime.cp",
        # Placed by hand, nothing builds them.
        CORE_V4_PATHS["core_v2_geolocations"],
        CORE_V4_PATHS["core_v2_institution_pic"],
    output:
        CORE_V4_PATHS["staging"],
    params:
        variant=CORE_V4_VARIANT,
        limit_flag=f"--limit {CORE_V4_LIMIT}" if CORE_V4_LIMIT else "",
        work_cap_flag=f"--work-cap {int(config['work_cap'])}" if config.get("work_cap") else "",
    resources:
        **CORE_V4_BIG_JOB,
        runtime=360,
    log:
        str(LOGGING_PATH / f"core_v4_transformation{CORE_V4_SUFFIX}.log"),
    shell:
        "python -m pipelines.core_v4.transformation --variant {params.variant} "
        "{params.limit_flag} {params.work_cap_flag} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"
