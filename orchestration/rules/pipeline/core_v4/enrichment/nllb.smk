rule core_v4_nllb:
    # Compute nodes have no internet. Download the model once on the login node:
    #   uv run python -m enrichment.nllb_translator.download
    input:
        CORE_V4_PATHS["staging"],
        _core_v4_gate("nllb"),
    output:
        temp(_core_v4_sentinel("nllb")),
    params:
        args=_core_v4_args,
    resources:
        slurm_partition="gpu-test",  # 12 h limit. A shard that times out resumes on rerun.
        gres="gpu:1",  # any GPU with 16 GB, the model needs 10 GB
        cpus_per_task=16,
        mem_mb=128000,  # 64 GB was OOM-killed
        runtime=lambda wildcards: 240 if wildcards.unit == "work-t0" else 360,
    log:
        _core_v4_log("nllb"),
    shell:
        "HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 "
        "python -m pipelines.core_v4.enrichment.nllb_translation {params.args} &> {log} && touch {output}"
