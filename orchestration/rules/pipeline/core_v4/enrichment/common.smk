# Every enrichment reads the staging duckdb and writes parquet files to <enrichment_dir>/<name>/<entity>/.
# Its shards run in parallel, each leaves an empty sentinel file, and success.smk turns those into one _SUCCESS.

CORE_V4_ENRICHMENTS = {
    "project": ["nllb", "topics", "theme", "minorities", "pillars", "dch"],
    "organization": ["regions", "geolocation"],
    "work": ["language", "topics", "dch"],
}

# NLLB translates about 140 projects/s on an A100.
# For dch and topics these are the shards of projects. Works have CORE_V4_ENGLISH_FILES.
CORE_V4_DEFAULT_SHARDS = {
    "nllb": 4,
    "language": 4,  # few, because each shard scans the whole works table
    "topics": 8,
    "minorities": 8,
    "pillars": 8,
    "dch": 2,
}

# english_works writes this many files and each of these enrichments runs one job per file.
# Fixed, because another number would rebuild the files while jobs are still reading them.
CORE_V4_ENGLISH_FILES = 1 if CORE_V4_LIMIT else 60
CORE_V4_ENGLISH_ENRICHMENTS = ["dch", "topics"]

# Works can be assembled while these are still missing some shards.
CORE_V4_CAN_BE_UNFINISHED = ["dch"]


wildcard_constraints:
    entity="project|work|organization",
    shard=r"\d+",
    n=r"\d+",


def _core_v4_names(option, known):
    names = {name.strip() for name in str(config.get(option) or "").split(",") if name.strip()}
    if names - set(known):
        raise WorkflowError(f"--config {option}: unknown enrichment(s) {sorted(names - set(known))}; choose from {known}")
    return names


def _core_v4_off():
    off = _core_v4_names("skip", CORE_V4_ENRICHMENTS["project"] + CORE_V4_ENRICHMENTS["organization"])
    if "topics" in off:
        off.add("theme")  # theme is computed from topics
    if int(config.get("geolocation_max_requests") or 0) <= 0:
        off.add("geolocation")
    return off


CORE_V4_OFF = _core_v4_off()
CORE_V4_UNFINISHED = _core_v4_names("unfinished", CORE_V4_CAN_BE_UNFINISHED)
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
    return 1 if CORE_V4_LIMIT else CORE_V4_DEFAULT_SHARDS[name]


def _core_v4_success(name, entity):
    return f"{CORE_V4_PATHS['enrichment_dir']}/{name}/{entity}/_SUCCESS"


def _core_v4_all_success(entity):
    return [_core_v4_success(name, entity) for name in CORE_V4_ENRICHMENTS[entity] if name not in CORE_V4_OFF]


def _core_v4_after_nllb(wildcards):
    return [] if "nllb" in CORE_V4_OFF else [_core_v4_success("nllb", wildcards.entity)]


def _core_v4_sentinel(name, entity="{entity}", shard="{shard}", n="{n}"):
    return f".snakemake/sentinels/enrichment/{CORE_V4_PIPELINE}/{name}/{entity}/s{shard}of{n}.done"


def _core_v4_log(name, entity="{entity}"):
    return str(LOGGING_PATH / f"core_v4_{name}_{entity}_s{{shard}}of{{n}}{CORE_V4_SUFFIX}.log")


def _core_v4_args(wildcards):
    return f"--variant {CORE_V4_VARIANT} --entity {wildcards.entity} --shard {wildcards.shard}/{wildcards.n}"
