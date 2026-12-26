# Every enrichment reads the staging duckdb and writes parquet files to <enrichment_dir>/<name>/<entity>/.
# Its shards run in parallel, each leaves an empty sentinel file, and success.smk turns those into one _SUCCESS.
#
# A unit is what one set of shards works on: project, organization, work-t0 or work-t1.
# Works run in two tiers: t0 are the works linked to a project, t1 all others.

CORE_V4_TEXT_ENRICHMENTS = ["nllb", "topics", "theme", "minorities", "pillars", "dch"]
CORE_V4_ORGANIZATION_ENRICHMENTS = ["regions", "geolocation"]

# NLLB translates about 420 works/s on an A100, and about 140 projects/s because their texts are longer.
# That is about 2 h per shard (work-t0: 0.6 h). The runtimes in nllb.smk are at least 3 times that, for slower GPUs.
CORE_V4_DEFAULT_SHARDS = {
    "nllb": {"project": 4, "work-t0": 6, "work-t1": 16},
    "topics": {"project": 8, "work-t0": 8, "work-t1": 32},
    "minorities": {"project": 8, "work-t0": 8, "work-t1": 32},
    "pillars": {"project": 8, "work-t0": 8, "work-t1": 32},
    "dch": {"project": 2, "work-t0": 2, "work-t1": 8},
}


wildcard_constraints:
    unit="project|work-t0|work-t1",
    shard=r"\d+",
    n=r"\d+",


def _core_v4_off():
    known = CORE_V4_TEXT_ENRICHMENTS + CORE_V4_ORGANIZATION_ENRICHMENTS
    off = {name.strip() for name in str(config.get("skip") or "").split(",") if name.strip()}
    if off - set(known):
        raise WorkflowError(f"--config skip: unknown enrichment(s) {sorted(off - set(known))}; choose from {known}")
    if "topics" in off:
        off.add("theme")  # theme is computed from topics
    if int(config.get("geolocation_max_requests") or 0) <= 0:
        off.add("geolocation")
    return off


CORE_V4_OFF = _core_v4_off()
CORE_V4_ASSEMBLE_SKIP = ",".join(sorted(CORE_V4_OFF))
CORE_V4_UNTRANSLATED_FLAG = "--allow-untranslated" if "nllb" in CORE_V4_OFF else ""


def _core_v4_split_unit(unit):
    entity, _, tier = unit.partition("-t")
    return entity, int(tier) if tier else None


def _core_v4_shards(name, unit):
    if name not in CORE_V4_DEFAULT_SHARDS:
        return 1
    _, tier = _core_v4_split_unit(unit)
    override = config.get(f"shards_{name}_t{tier}") or config.get(f"shards_{name}") or config.get("shards")
    if override:
        return int(override)
    return 1 if CORE_V4_LIMIT else CORE_V4_DEFAULT_SHARDS[name][unit]


def _core_v4_success(name, unit):
    # For work-t1 this is the plain _SUCCESS, which is only written once both tiers are complete.
    entity, tier = _core_v4_split_unit(unit)
    return f"{CORE_V4_PATHS['enrichment_dir']}/{name}/{entity}/_SUCCESS{'.tier0' if tier == 0 else ''}"


def _core_v4_all_success(unit):
    names = CORE_V4_ORGANIZATION_ENRICHMENTS if unit == "organization" else CORE_V4_TEXT_ENRICHMENTS
    return [_core_v4_success(name, unit) for name in names if name not in CORE_V4_OFF]


def _core_v4_after_nllb(wildcards):
    return [] if "nllb" in CORE_V4_OFF else [_core_v4_success("nllb", wildcards.unit)]


def _core_v4_gate(name):
    # Projects run first, then tier 0, then tier 1.
    # ancient() means: this file must exist, but a newer version of it does not trigger a rerun.
    def gate(wildcards):
        if wildcards.unit == "work-t0":
            return [ancient(CORE_V4_PATHS["projects"])]
        if wildcards.unit == "work-t1":
            return [ancient(_core_v4_success(name, "work-t0"))]
        return []

    return gate


def _core_v4_sentinel(name, unit="{unit}", shard="{shard}", n="{n}"):
    return f".snakemake/sentinels/enrichment/{CORE_V4_PIPELINE}/{name}/{unit}/s{shard}of{n}.done"


def _core_v4_log(name, unit="{unit}"):
    return str(LOGGING_PATH / f"core_v4_{name}_{unit}_s{{shard}}of{{n}}{CORE_V4_SUFFIX}.log")


def _core_v4_args(wildcards):
    entity, tier = _core_v4_split_unit(wildcards.unit)
    tier_flag = "" if tier is None else f"--tier {tier}"
    return f"--variant {CORE_V4_VARIANT} --entity {entity} {tier_flag} --shard {wildcards.shard}/{wildcards.n}"


def _core_v4_mem_mb(mem_mb):
    # work-t1 loads the translations of all works: 128 GB was OOM-killed, 240 GB worked.
    return lambda wildcards: 240000 if wildcards.unit == "work-t1" else mem_mb
