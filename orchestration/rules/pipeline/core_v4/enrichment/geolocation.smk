CORE_V4_GEOLOCATION_SUCCESS = _core_v4_success("geolocation", "organization")


rule core_v4_geolocation:
    # Costs money, so it only runs with --config geolocation_max_requests=N, and after all other project enrichments.
    # When the budget runs out no _SUCCESS is written and the job fails with a missing output.
    # Rerun with a larger N: answers are cached and not paid twice.
    input:
        CORE_V4_PATHS["staging"],
        [
            ancient(path)
            for path in _core_v4_all_success("project") + _core_v4_all_success("organization")
            if path != CORE_V4_GEOLOCATION_SUCCESS
        ],
    output:
        CORE_V4_GEOLOCATION_SUCCESS,
    params:
        variant=CORE_V4_VARIANT,
        max_requests=int(config.get("geolocation_max_requests") or 0),
        permanent="--permanent" if str(config.get("geolocation_permanent")).lower() in ("1", "true", "yes") else "",
    resources:
        slurm_partition=CORE_V4_PARTITION,
        mem_mb=16000,
        runtime=720,
        cpus_per_task=2,
    log:
        str(LOGGING_PATH / f"core_v4_geolocation{CORE_V4_SUFFIX}.log"),
    shell:
        "JOB_MEM_MB={resources.mem_mb} python -m pipelines.core_v4.enrichment.geolocation --variant {params.variant} "
        "--max-requests {params.max_requests} {params.permanent} &> {log}"
