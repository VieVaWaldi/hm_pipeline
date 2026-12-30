# Every enrichment reads the staging duckdb and writes parquet files to <enrichment_dir>/<name>/<entity>/.
# Its shards run in parallel, each leaves an empty sentinel file, and success.smk turns those into one _SUCCESS.

CORE_V4_TEXT_ENRICHMENTS = ["nllb", "topics", "theme", "minorities", "pillars", "dch"]
CORE_V4_ORGANIZATION_ENRICHMENTS = ["regions", "geolocation"]

# NLLB translates about 420 works/s on an A100, and about 140 projects/s because their texts are longer.
# That is about 2 h per shard for 50M works. The runtime in nllb.smk is at least 3 times that, for slower GPUs.
# Works of dch and topics are not in here, see CORE_V4_ENGLISH_FILES.
CORE_V4_DEFAULT_SHARDS = {
    "nllb": {"project": 4, "work": 18},
    "language": {"work": 4},  # few, because each shard scans the whole works table
    "topics": {"project": 8},
    "minorities": {"project": 8, "work": 40},
    "pillars": {"project": 8, "work": 40},
    "dch": {"project": 2},
}

# english_works writes this many files and each of these enrichments runs one job per file.
# Fixed, because another number would rebuild the files while jobs are still reading them.
CORE_V4_ENGLISH_FILES = 1 if CORE_V4_LIMIT else 60
CORE_V4_ENGLISH_ENRICHMENTS = ["dch", "topics"]


wildcard_constraints:
    entity="project|work|organization",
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


def _core_v4_shards(name, entity):
    if name not in CORE_V4_DEFAULT_SHARDS:
        return 1
    override = config.get(f"shards_{name}") or config.get("shards")
    if entity == "work" and name in CORE_V4_ENGLISH_ENRICHMENTS:
        if override and int(override) != CORE_V4_ENGLISH_FILES:
            raise WorkflowError(
                f"{name} of works needs {CORE_V4_ENGLISH_FILES} shards, one per file of English works, not {override}. "
                f"Use --config shards_{name} only with a target that has no works."
            )
        return CORE_V4_ENGLISH_FILES
    if override:
        return int(override)
    return 1 if CORE_V4_LIMIT else CORE_V4_DEFAULT_SHARDS[name][entity]


def _core_v4_success(name, entity):
    return f"{CORE_V4_PATHS['enrichment_dir']}/{name}/{entity}/_SUCCESS"


def _core_v4_all_success(entity):
    names = CORE_V4_ORGANIZATION_ENRICHMENTS if entity == "organization" else CORE_V4_TEXT_ENRICHMENTS
    return [_core_v4_success(name, entity) for name in names if name not in CORE_V4_OFF]


def _core_v4_after_nllb(wildcards):
    return [] if "nllb" in CORE_V4_OFF else [_core_v4_success("nllb", wildcards.entity)]


def _core_v4_works_after_projects(wildcards):
    # ancient() means: this file must exist, but a newer version of it does not trigger a rerun.
    return [ancient(CORE_V4_PATHS["projects"])] if wildcards.entity == "work" else []


def _core_v4_sentinel(name, entity="{entity}", shard="{shard}", n="{n}"):
    return f".snakemake/sentinels/enrichment/{CORE_V4_PIPELINE}/{name}/{entity}/s{shard}of{n}.done"


def _core_v4_log(name, entity="{entity}"):
    return str(LOGGING_PATH / f"core_v4_{name}_{entity}_s{{shard}}of{{n}}{CORE_V4_SUFFIX}.log")


def _core_v4_args(wildcards):
    return f"--variant {CORE_V4_VARIANT} --entity {wildcards.entity} --shard {wildcards.shard}/{wildcards.n}"


def _core_v4_mem_mb(mem_mb):
    # Works load the translations of all works: 128 GB was OOM-killed, 240 GB worked.
    return lambda wildcards: 240000 if wildcards.entity == "work" else mem_mb
