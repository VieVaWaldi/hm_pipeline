"""core_v4 assemble: the last stage of each chain.

    core_v4_assemble_projects       staging + every enabled projects-chain _SUCCESS       -> core_v4_projects.duckdb
    core_v4_assemble_works_linked   staging + every tier-0 works _SUCCESS.tier0           -> core_v4_works_linked.duckdb
                                    (assemble --tier 0: the project-linked works only)
    core_v4_assemble_works          staging + every works _SUCCESS (both tiers complete)  -> core_v4_works.duckdb

Separate duckdbs so results exist in stages: the tier-0 works enrichments carry an ordering-only (ancient) input on the
projects duckdb, the tier-1 ones on the tier-0 markers, see enrichment.smk's `_core_v4_gate`. The linked file is a
subset of the full works file (same columns, rows of tier 1 absent); serve it until the full one exists.

`skip` (--config skip=..., plus whatever cannot run without it, and geolocation while it has no
budget) is passed as --skip; it is a rule param, so changing it reruns assemble.
"""


def _core_v4_report(stage):
    return f"reports/pipelines/{CORE_V4_PIPELINE}/{stage}{CORE_V4_SUFFIX}.md"


CORE_V4_PROJECTS_TARGETS = [_core_v4_report("staging"), _core_v4_report("projects")]
CORE_V4_WORKS_LINKED_TARGETS = [_core_v4_report("staging"), _core_v4_report("works_linked")]
# everything: the linked file too, so it is there first even when only core_v4_works is asked for
CORE_V4_WORKS_TARGETS = [*CORE_V4_WORKS_LINKED_TARGETS, _core_v4_report("works")]
CORE_V4_WORKS_BASE_TARGETS = [_core_v4_report("staging"), _core_v4_report("works_base")]
# everything an index build needs: the enriched projects file + all works and relations without work enrichments
CORE_V4_BASE_TARGETS = [*CORE_V4_PROJECTS_TARGETS, _core_v4_report("works_base")]

_CORE_V4_ASSEMBLE_RESOURCES = dict(
    slurm_partition=CORE_V4_PARTITION, mem_mb=CORE_V4_MEM_MB, runtime=CORE_V4_RUNTIME, cpus_per_task=CORE_V4_CPUS
)
_CORE_V4_ASSEMBLE_WORKS_RESOURCES = {**_CORE_V4_ASSEMBLE_RESOURCES, "runtime": CORE_V4_WORKS_ASSEMBLE_RUNTIME}  # the full 50M works


rule core_v4_assemble_projects:
    input:
        CORE_V4_PATHS["staging"],
        _core_v4_chain_success("projects"),
    output:
        CORE_V4_PATHS["projects"],
    params:
        variant=CORE_V4_VARIANT,
        skip=CORE_V4_ASSEMBLE_SKIP,
        skip_flag=f"--skip {CORE_V4_ASSEMBLE_SKIP}" if CORE_V4_ASSEMBLE_SKIP else "",
    resources:
        **_CORE_V4_ASSEMBLE_RESOURCES,
    log:
        str(LOGGING_PATH / f"core_v4_assemble_projects{CORE_V4_SUFFIX}.log"),
    shell:
        "uv run python -m pipelines.core_v4.assemble --entity project --variant {params.variant} {params.skip_flag} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"


rule core_v4_assemble_works_linked:
    # Tier 0 only: needs just the tier-0 markers, so it can run long before the org-only works are enriched.
    input:
        CORE_V4_PATHS["staging"],
        _core_v4_chain_success("works_linked"),
    output:
        CORE_V4_PATHS["works_linked"],
    params:
        variant=CORE_V4_VARIANT,
        skip=CORE_V4_ASSEMBLE_SKIP,
        skip_flag=f"--skip {CORE_V4_ASSEMBLE_SKIP}" if CORE_V4_ASSEMBLE_SKIP else "",
    resources:
        **_CORE_V4_ASSEMBLE_RESOURCES,
    log:
        str(LOGGING_PATH / f"core_v4_assemble_works_linked{CORE_V4_SUFFIX}.log"),
    shell:
        "uv run python -m pipelines.core_v4.assemble --entity work --tier 0 --variant {params.variant} {params.skip_flag} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"


rule core_v4_assemble_works:
    input:
        CORE_V4_PATHS["staging"],
        _core_v4_chain_success("works"),
    output:
        CORE_V4_PATHS["works"],
    params:
        variant=CORE_V4_VARIANT,
        skip=CORE_V4_ASSEMBLE_SKIP,
        skip_flag=f"--skip {CORE_V4_ASSEMBLE_SKIP}" if CORE_V4_ASSEMBLE_SKIP else "",
    resources:
        **_CORE_V4_ASSEMBLE_WORKS_RESOURCES,
    log:
        str(LOGGING_PATH / f"core_v4_assemble_works{CORE_V4_SUFFIX}.log"),
    shell:
        "uv run python -m pipelines.core_v4.assemble --entity work --variant {params.variant} {params.skip_flag} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"


rule core_v4_assemble_works_base:
    # ALL works (the trimmed 50M) and their relations with every work enrichment skipped: the columns exist with their
    # defaults (is_translated false, is_ch NULL, minority_qid [], pillars 0, theme NULL) and relation_topic is empty. Needs
    # nothing but the transformation, so it runs right after it, in parallel with the enrichments, and together with
    # core_v4_projects (enriched projects, organizations, project<->org relations) it is everything an index build needs
    # (ATTACH both files). Superseded by core_v4_works once the work enrichments are done.
    input:
        CORE_V4_PATHS["staging"],
    output:
        CORE_V4_PATHS["works_base"],
    params:
        variant=CORE_V4_VARIANT,
        skip="nllb,topics,theme,dch,minorities,pillars",
    resources:
        **_CORE_V4_ASSEMBLE_WORKS_RESOURCES,
    log:
        str(LOGGING_PATH / f"core_v4_assemble_works_base{CORE_V4_SUFFIX}.log"),
    shell:
        "uv run python -m pipelines.core_v4.assemble --entity work --variant {params.variant} --skip {params.skip} "
        "--out {output} --mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"
