# --config keys, all optional:
#   limit=N                     dev sample of N projects, works and organizations, written to separate *_limit files
#   skip=nllb,dch               leave these enrichments out
#   unfinished=dch              build the works file with the dch results that exist so far
#   shards=N                    shard count of every enrichment
#   shards_<name>=N             shard count of one enrichment
#   geolocation_max_requests=N  Mapbox budget, geolocation only runs when N > 0
#   geolocation_permanent=true  store Mapbox answers permanently (paid)

from common.config.pipelines import get_pipeline_paths

CORE_V4_LIMIT = int(config["limit"]) if config.get("limit") else None
CORE_V4_VARIANT = "limit" if CORE_V4_LIMIT else "full"
CORE_V4_SUFFIX = "_limit" if CORE_V4_LIMIT else ""
CORE_V4_PIPELINE = f"core_v4{CORE_V4_SUFFIX}"

_core_v4_config = get_pipeline_paths()[CORE_V4_PIPELINE]
CORE_V4_PATHS = {
    "staging": _core_v4_config[f"path_duck_staging{CORE_V4_SUFFIX}"],
    "projects": _core_v4_config[f"path_duck_projects{CORE_V4_SUFFIX}"],
    "works": _core_v4_config[f"path_duck_works{CORE_V4_SUFFIX}"],
    "works_base": _core_v4_config[f"path_duck_works_base{CORE_V4_SUFFIX}"],
    "core_v2_geolocations": _core_v4_config["path_core_v2_geolocations"],
    "core_v2_institution_pic": _core_v4_config["path_core_v2_institution_pic"],
    "enrichment_dir": _core_v4_config[f"path_enrichment_dir{CORE_V4_SUFFIX}"].rstrip("/"),
}

# Slurm starts the job on whichever of these has a fitting node first.
CORE_V4_PARTITION = "fat,standard,long"

# For the transformation and the works files. Each rule adds its runtime in minutes: keep it short,
# because a 72 h request waited over an hour in the queue while short ones fill gaps.
CORE_V4_BIG_JOB = dict(slurm_partition=CORE_V4_PARTITION, mem_mb=200000, cpus_per_task=32)
