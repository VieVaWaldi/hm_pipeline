rule core_v4_dch:
    wildcard_constraints:
        entity="project",
    input:
        CORE_V4_PATHS["staging"],
        _core_v4_after_nllb,
        _core_v4_works_after_projects,
    output:
        temp(_core_v4_sentinel("dch")),
    params:
        args=_core_v4_args,
        untranslated=CORE_V4_UNTRANSLATED_FLAG,
    resources:
        slurm_partition="gpu-test",  # 12 h limit. A shard that times out resumes on rerun.
        gres="gpu:a100:1",
        constraint="a100_80gb",  # the batch size is tuned for 80 GB
        cpus_per_task=16,
        mem_mb=_core_v4_mem_mb(128000),
        runtime=720,
    log:
        _core_v4_log("dch"),
    shell:
        "JOB_MEM_MB={resources.mem_mb} python -m pipelines.core_v4.enrichment.dch_classification {params.args} {params.untranslated} "
        "&> {log} && touch {output}"


rule core_v4_dch_works:
    # Many short jobs on any A100: each reads one file of English works. Shard 0 has the newest works, to run it first add
    #   --prioritize .snakemake/sentinels/enrichment/core_v4/dch/work/s0of60.done
    input:
        _core_v4_success("english_works", "work"),
    output:
        temp(_core_v4_sentinel("dch", entity="work")),
    params:
        variant=CORE_V4_VARIANT,
    resources:
        slurm_partition="gpu,gpu-test",
        gres="gpu:a100:1",
        cpus_per_task=8,
        mem_mb=32000,
        runtime=120,
    log:
        _core_v4_log("dch", entity="work"),
    shell:
        "HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 "
        "JOB_MEM_MB={resources.mem_mb} python -m pipelines.core_v4.enrichment.dch_classification --variant {params.variant} --entity work "
        "--shard {wildcards.shard}/{wildcards.n} &> {log} && touch {output}"
