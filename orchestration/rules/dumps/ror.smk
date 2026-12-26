rule download_ror_dump:
    # The output is a marker, not the JSON. With the JSON as output, Snakemake would download
    # again whenever this rule changes or the JSON is deleted after loading.
    # Already have the dump? Create the marker with the duckdb's timestamp so the load does not rerun:
    #   touch -r <path_duck> <path_raw_marker>
    output:
        DUMP_PATHS["ror_dump"]["path_raw_marker"],
    params:
        raw=DUMP_PATHS["ror_dump"]["path_raw"],
    resources:
        mem_mb=4000,
        runtime=30,
        cpus_per_task=2,
    log:
        str(LOGGING_PATH / "download_ror_dump.log"),
    shell:
        "bash src/sources/dumps/ror/download.sh {output} {params.raw} &> {log}"


rule load_ror_dump:
    input:
        rules.download_ror_dump.output,
    output:
        DUMP_PATHS["ror_dump"]["path_duck"],
    log:
        str(LOGGING_PATH / "load_ror_dump.log"),
    shell:
        "python -m sources.dumps.ror.loader &> {log}"
