rule core_v4_minorities:
    wildcard_constraints:
        entity="project",
    input:
        CORE_V4_PATHS["staging"],
        rules.load_minorities.output,
        _core_v4_after_nllb,
    output:
        temp(_core_v4_sentinel("minorities")),
    params:
        args=_core_v4_args,
        untranslated=CORE_V4_UNTRANSLATED_FLAG,
    resources:
        slurm_partition=CORE_V4_PARTITION,
        mem_mb=128000,
        runtime=1440,
        cpus_per_task=16,
    log:
        _core_v4_log("minorities"),
    shell:
        "JOB_MEM_MB={resources.mem_mb} python -m pipelines.core_v4.enrichment.minorities {params.args} {params.untranslated} "
        "--workers {resources.cpus_per_task} &> {log} && touch {output}"


rule core_v4_minorities_works:
    # Each job reads one file of English works.
    input:
        _core_v4_success("english_works", "work"),
        rules.load_minorities.output,
    output:
        temp(_core_v4_sentinel("minorities", entity="work")),
    resources:
        slurm_partition=CORE_V4_PARTITION,
        mem_mb=32000,  # an estimate, not measured yet
        runtime=60,
        cpus_per_task=8,
    log:
        _core_v4_log("minorities", entity="work"),
    shell:
        "JOB_MEM_MB={resources.mem_mb} python -m pipelines.core_v4.enrichment.minorities {CORE_V4_LIMIT_FLAG} --entity work "
        "--shard {wildcards.shard}/{wildcards.n} --workers {resources.cpus_per_task} &> {log} && touch {output}"
