# DuckDB ignores the Slurm limits and would be OOM-killed. So both rules pass their threads on, and stage
# also its memory. The load has a fixed DuckDB limit far below its mem_mb, see DUCKDB_MEMORY_LIMIT in loader.py.


rule download_openaire_dump:
    # The output is a marker, not the folder. With directory() as output, Snakemake would
    # delete everything already downloaded before a rerun.
    # Already have the dump? Create the marker with the duckdb's timestamp so the load does not rerun:
    #   touch -r <path_duck> <path_raw_marker>
    output:
        DUMP_PATHS["openaire_dump"]["path_raw_marker"],
    resources:
        mem_mb=64000,
        runtime=4320,
        cpus_per_task=32,
    log:
        str(LOGGING_PATH / "download_openaire_dump.log"),
    shell:
        "bash src/sources/dumps/openaire/download.sh {output} &> {log}"


rule load_openaire_dump:
    input:
        rules.download_openaire_dump.output,
    output:
        DUMP_PATHS["openaire_dump"]["path_duck"],
    resources:
        mem_mb=1000000,
        runtime=720,
        cpus_per_task=32,
    log:
        str(LOGGING_PATH / "load_openaire_dump.log"),
    shell:
        "python -m sources.dumps.openaire.loader --threads {resources.cpus_per_task} &> {log}"


rule stage_openaire_dump:
    input:
        rules.load_openaire_dump.output,
    output:
        DUMP_PATHS["openaire_dump"]["path_duck_staging"],
    resources:
        mem_mb=200000,
        runtime=4320,
        cpus_per_task=32,
    log:
        str(LOGGING_PATH / "stage_openaire_dump.log"),
    shell:
        "python -m sources.dumps.openaire.staging --mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"
