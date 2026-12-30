from pathlib import Path


rule core_v4_topics_model:
    # Built once from project texts, so that every shard of projects and works scores with the same model.
    # ancient(): a newer staging must not rebuild it, or projects and works would be scored with different models.
    # To rebuild it on purpose, use --forcerun core_v4_topics_model.
    input:
        ancient(CORE_V4_PATHS["staging"]),
        DUMP_PATHS["oa_topics"]["path_raw"],
        [] if "nllb" in CORE_V4_OFF else ancient(_core_v4_success("nllb", "project")),
    output:
        f"{CORE_V4_PATHS['enrichment_dir']}/topics/tfidf_model.pkl",
    params:
        variant=CORE_V4_VARIANT,
        untranslated=CORE_V4_UNTRANSLATED_FLAG,
    resources:
        slurm_partition=CORE_V4_PARTITION,
        mem_mb=64000,
        runtime=240,
        cpus_per_task=8,
    log:
        str(LOGGING_PATH / f"core_v4_topics_model{CORE_V4_SUFFIX}.log"),
    shell:
        "JOB_MEM_MB={resources.mem_mb} python -m pipelines.core_v4.enrichment.topic_modelling --variant {params.variant} "
        "--build-model {params.untranslated} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"


rule core_v4_topics:
    wildcard_constraints:
        entity="project",
    input:
        CORE_V4_PATHS["staging"],
        rules.core_v4_topics_model.output,
        _core_v4_after_nllb,
        _core_v4_works_after_projects,
    output:
        temp(_core_v4_sentinel("topics")),
    params:
        args=_core_v4_args,
        untranslated=CORE_V4_UNTRANSLATED_FLAG,
    resources:
        slurm_partition=CORE_V4_PARTITION,
        mem_mb=_core_v4_mem_mb(64000),
        runtime=1440,
        cpus_per_task=16,
    log:
        _core_v4_log("topics"),
    shell:
        "JOB_MEM_MB={resources.mem_mb} python -m pipelines.core_v4.enrichment.topic_modelling {params.args} {params.untranslated} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log} && touch {output}"


def _core_v4_topics_model_if_missing(wildcards):
    # An existing model is not named as an input. Snakemake would otherwise also check what it was built from,
    # and translate the projects again when the staging is newer.
    model = rules.core_v4_topics_model.output[0]
    return [] if Path(model).exists() else [model]


rule core_v4_topics_works:
    # Each job reads one file of English works.
    input:
        _core_v4_success("english_works", "work"),
        _core_v4_topics_model_if_missing,
    output:
        temp(_core_v4_sentinel("topics", entity="work")),
    params:
        variant=CORE_V4_VARIANT,
    resources:
        slurm_partition=CORE_V4_PARTITION,
        mem_mb=32000,  # an estimate, not measured yet
        runtime=240,
        cpus_per_task=16,
    log:
        _core_v4_log("topics", entity="work"),
    shell:
        "JOB_MEM_MB={resources.mem_mb} python -m pipelines.core_v4.enrichment.topic_modelling --variant {params.variant} --entity work "
        "--shard {wildcards.shard}/{wildcards.n} --threads {resources.cpus_per_task} &> {log} && touch {output}"
