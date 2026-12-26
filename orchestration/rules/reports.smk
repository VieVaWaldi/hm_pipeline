_ROR_VERSION = DUMP_PATHS["ror_dump"]["version"]
_OPENAIRE_VERSION = DUMP_PATHS["openaire_dump"]["version"]

REPORT_NAME_ROR_DUMP = f"ror_dump_{_ROR_VERSION}"
REPORT_NAME_OPENAIRE_DUMP = f"openaire_dump_{_OPENAIRE_VERSION}"
REPORT_NAME_OPENAIRE_DUMP_STAGING_V4 = f"openaire_dump_staging_v4_{_OPENAIRE_VERSION}"
REPORT_NAME_MINORITIES = "minorities"
REPORT_NAME_OA_TOPICS = "oa_topics"

# Every preset sets runtime, because the profile default ends up as a 48 min Slurm limit.
REPORT_RESOURCES = {
    "small": dict(mem_mb=16000, cpus_per_task=4, runtime=120, slurm_partition="fat"),
    "medium": dict(mem_mb=32000, cpus_per_task=8, runtime=240, slurm_partition="fat"),
    "openaire": dict(mem_mb=128000, cpus_per_task=16, runtime=4320, slurm_partition="fat"),
    "core_v4": dict(
        mem_mb=128000, cpus_per_task=16, runtime=CORE_V4_REPORT_RUNTIME, slurm_partition=CORE_V4_PARTITION
    ),
}

# Report path under reports/ (without .md): (input, resource preset).
# generate_reports derives the same paths from config/*.yaml and writes nothing if they differ.
REPORTS = {
    f"sources/dumps/{REPORT_NAME_ROR_DUMP}": (rules.load_ror_dump.output, "small"),
    f"sources/dumps/{REPORT_NAME_MINORITIES}": (rules.load_minorities.output, "small"),
    f"sources/dumps/{REPORT_NAME_OA_TOPICS}": (rules.load_oa_topics.output, "small"),
    f"sources/dumps/{REPORT_NAME_OPENAIRE_DUMP}": (rules.load_openaire_dump.output, "openaire"),
    f"sources/dumps/{REPORT_NAME_OPENAIRE_DUMP_STAGING_V4}": (rules.stage_openaire_dump_v4.output, "openaire"),
    **{
        f"sources/apis/{source}/{query_id}": (f"data/checkpoints/loading/{source}_{query_id}/mtime.cp", "medium")
        for source in QUERY_SOURCES
        for query_id in get_query_settings()[source].queries
    },
    f"pipelines/{CORE_V4_PIPELINE}/staging{CORE_V4_SUFFIX}": (rules.core_v4_transformation.output, "core_v4"),
    f"pipelines/{CORE_V4_PIPELINE}/projects{CORE_V4_SUFFIX}": (rules.core_v4_assemble_projects.output, "core_v4"),
    f"pipelines/{CORE_V4_PIPELINE}/works_linked{CORE_V4_SUFFIX}": (rules.core_v4_assemble_works_linked.output, "core_v4"),
    f"pipelines/{CORE_V4_PIPELINE}/works{CORE_V4_SUFFIX}": (rules.core_v4_assemble_works.output, "core_v4"),
    f"pipelines/{CORE_V4_PIPELINE}/works_base{CORE_V4_SUFFIX}": (rules.core_v4_assemble_works_base.output, "core_v4"),
}


def _report_input(wildcards):
    report_input, _ = REPORTS[wildcards.report]
    return report_input


def _report_resource(key):
    def lookup(wildcards):
        _, preset = REPORTS[wildcards.report]
        return REPORT_RESOURCES[preset][key]

    return lookup


rule report:
    wildcard_constraints:
        report="|".join(REPORTS),
    input:
        _report_input,
    output:
        "reports/{report}.md",
    log:
        str(LOGGING_PATH / "reports/{report}.log"),
    resources:
        mem_mb=_report_resource("mem_mb"),
        cpus_per_task=_report_resource("cpus_per_task"),
        runtime=_report_resource("runtime"),
        slurm_partition=_report_resource("slurm_partition"),
    shell:
        # DuckDB ignores the Slurm memory limit and would be OOM-killed without explicit caps.
        "python -m common.report.generate_reports --only {output} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"


rule ingest_dumps:
    input:
        f"reports/sources/dumps/{REPORT_NAME_ROR_DUMP}.md",
        f"reports/sources/dumps/{REPORT_NAME_OPENAIRE_DUMP_STAGING_V4}.md",
