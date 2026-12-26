def _core_v4_report(stage):
    return f"reports/pipelines/{CORE_V4_PIPELINE}/{stage}{CORE_V4_SUFFIX}.md"


CORE_V4_PROJECTS_TARGETS = [_core_v4_report("staging"), _core_v4_report("projects")]
CORE_V4_WORKS_LINKED_TARGETS = [_core_v4_report("staging"), _core_v4_report("works_linked")]
CORE_V4_WORKS_TARGETS = [*CORE_V4_WORKS_LINKED_TARGETS, _core_v4_report("works")]
CORE_V4_WORKS_BASE_TARGETS = [_core_v4_report("staging"), _core_v4_report("works_base")]
CORE_V4_BASE_TARGETS = [*CORE_V4_PROJECTS_TARGETS, _core_v4_report("works_base")]


rule core_v4_assemble_projects:
    input:
        CORE_V4_PATHS["staging"],
        _core_v4_all_success("project"),
        _core_v4_all_success("organization"),
    output:
        CORE_V4_PATHS["projects"],
    params:
        variant=CORE_V4_VARIANT,
        skip=CORE_V4_ASSEMBLE_SKIP,
        skip_flag=f"--skip {CORE_V4_ASSEMBLE_SKIP}" if CORE_V4_ASSEMBLE_SKIP else "",
    resources:
        **CORE_V4_BIG_JOB,
        runtime=360,
    log:
        str(LOGGING_PATH / f"core_v4_assemble_projects{CORE_V4_SUFFIX}.log"),
    shell:
        "python -m pipelines.core_v4.assemble --entity project --variant {params.variant} {params.skip_flag} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"


rule core_v4_assemble_works_linked:
    # Only the works linked to a project, so that they are ready long before the rest is enriched.
    input:
        CORE_V4_PATHS["staging"],
        _core_v4_all_success("work-t0"),
    output:
        CORE_V4_PATHS["works_linked"],
    params:
        variant=CORE_V4_VARIANT,
        skip=CORE_V4_ASSEMBLE_SKIP,
        skip_flag=f"--skip {CORE_V4_ASSEMBLE_SKIP}" if CORE_V4_ASSEMBLE_SKIP else "",
    resources:
        **CORE_V4_BIG_JOB,
        runtime=360,
    log:
        str(LOGGING_PATH / f"core_v4_assemble_works_linked{CORE_V4_SUFFIX}.log"),
    shell:
        "python -m pipelines.core_v4.assemble --entity work --tier 0 --variant {params.variant} {params.skip_flag} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"


rule core_v4_assemble_works:
    input:
        CORE_V4_PATHS["staging"],
        _core_v4_all_success("work-t1"),
    output:
        CORE_V4_PATHS["works"],
    params:
        variant=CORE_V4_VARIANT,
        skip=CORE_V4_ASSEMBLE_SKIP,
        skip_flag=f"--skip {CORE_V4_ASSEMBLE_SKIP}" if CORE_V4_ASSEMBLE_SKIP else "",
    resources:
        **CORE_V4_BIG_JOB,
        runtime=720,
    log:
        str(LOGGING_PATH / f"core_v4_assemble_works{CORE_V4_SUFFIX}.log"),
    shell:
        "python -m pipelines.core_v4.assemble --entity work --variant {params.variant} {params.skip_flag} "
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
        skip="nllb,topics,theme,dch,minorities,pillars",
    resources:
        **CORE_V4_BIG_JOB,
        runtime=720,
    log:
        str(LOGGING_PATH / f"core_v4_assemble_works_base{CORE_V4_SUFFIX}.log"),
    shell:
        "python -m pipelines.core_v4.assemble --entity work --variant {params.variant} --skip {params.skip} "
        "--out {output} --mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"
