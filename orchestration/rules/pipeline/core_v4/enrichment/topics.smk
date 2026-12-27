rule core_v4_topics_model:
    # Built once from project texts, so that every shard of projects and works scores with the same model.
    input:
        CORE_V4_PATHS["staging"],
        DUMP_PATHS["oa_topics"]["path_raw"],
        [] if "nllb" in CORE_V4_OFF else _core_v4_success("nllb", "project"),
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
        "python -m pipelines.core_v4.enrichment.topic_modelling --variant {params.variant} "
        "--build-model {params.untranslated} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log}"


rule core_v4_topics:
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
        "python -m pipelines.core_v4.enrichment.topic_modelling {params.args} {params.untranslated} "
        "--mem-mb {resources.mem_mb} --threads {resources.cpus_per_task} &> {log} && touch {output}"
