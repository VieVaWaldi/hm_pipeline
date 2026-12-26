# Orchestration

This pipeline is controlled with Snakemake.
Rule files mirror where the code they invoke lives.

```
orchestration/
├── Snakefile                       # entry point
├── rules/
│   ├── api_runner/                 # ↔ src/sources/apis/
│   │   ├── extract.smk             # incremental extraction
│   │   └── load.smk                # incremental loading into duckdb
│   ├── dumps.smk                   # ↔ src/sources/dumps/
│   ├── external/                   # ↔ src/sources/external/
│   │   └── meta_heritage.smk
│   └── pipeline/                   # ↔ pipeline-level code
│       ├── core_v3/
│       │   ├── merge.smk           # transformation -> core_v3_staging.duckdb (+ shared CORE_V3_* resources)
│       │   └── enrichment.smk
│       └── core_v4/
│           ├── merge.smk           # transformation -> core_v4_staging.duckdb
│           ├── enrichment.smk      # side-parquet enrichments + `_SUCCESS` finalize
│           └── assemble.smk        # assemble --entity project|work, reports
└── profiles/slurm/                 # SLURM executor config for HPC runs
```

## Running

All commands below are run from the repo `root` with `-s orchestration/Snakefile`).

Locally:
```
ENV=dev uv run snakemake -s orchestration/Snakefile --cores 4 core_v4
```

On the HPC:
```
ENV=prod uv run snakemake -s orchestration/Snakefile --workflow-profile orchestration/profiles/slurm core_v4
```

Smoke test:
```
# Use --config limit=500
```

...```bash
...uv run python -m common.report.generate_reports
...```


### Rule core_v4_raw

`core_v4_raw` extracts and loads all relevant sources into duckdb ready format for core_v4.
`reports` will be creates for all sources.

* no inputs, maybe use --forcerun?

### Rule core_v4

`core_v4` transforms, enriches and thereby creates the finished core_v4 model.
In case source files are missing, snakemake will process the dependencies.
`reports` will be creates for all sources and core_v4.

* We split works and projects (projects gets orgs etc)
* 4.1 is_english flag only for works
* 4.2 maybe ll be nllb for works

### Rule core_v4_serve

`core_v4` transforms, enriches and thereby creates the finished core_v4 model.
In case source files are missing, snakemake will process the dependencies.
`reports` will be creates for all sources and core_v4.

.... fix after refactor:

## The core_v4 WIP WIP WIP WIP WIP

`core_v4_projects`
`core_v4_works_linked`
`core_v4_works` and 
`core_v4` (all of them) run the core_v4 chain: 
staging (transformation) -> enrichments -> assemble -> reports. 

```
core_v4_projects:  staging -> {nllb -> topics -> theme, minorities, pillars, dch}(project), {regions, geolocation}(organization)
                   -> assemble --entity project -> reports/pipelines/core_v4/{staging,projects}.md
core_v4_works_linked: staging -> {nllb -> topics -> theme, minorities, pillars, dch}(work, --tier 0: the project-linked works, ~5M)
                   -> assemble --entity work --tier 0 -> reports/pipelines/core_v4/{staging,works_linked}.md
core_v4_works:     core_v4_works_linked, then the same for tier 1 (the org-only works, ~45M)
                   -> assemble --entity work -> reports/pipelines/core_v4/{staging,works_linked,works}.md
```

* @TODO whats ancient?

Config keys (`--config key=value ...`), all optional:

| key | effect |
|---|---|
| `limit=N` | switch the whole DAG to the `core_v4_limit` variant; N goes to the transformation as `--limit`. It is a rule param, so changing N reruns the transformation and everything after it |
| `work_cap=N` | transformation `--work-cap N` |
| `skip=nllb,dch` | leave these enrichments out (names: nllb, topics, theme, minorities, pillars, dch, regions, geolocation); assemble gets `--skip`; text enrichments get `--allow-untranslated` when nllb is skipped; skipping topics also skips theme |
| `geolocation_max_requests=N` | Mapbox budget; geolocation is only part of the DAG when N > 0 (default: off) |
| `geolocation_permanent=true` | send `--permanent` (billed, $5/1,000). Default is temporary geocoding (free tier) |
| `shards=N`, `shards_<name>=N` | override the shard count of every / one enrichment (theme, regions, geolocation are always 1) |
| `shards_<name>_t0=N`, `shards_<name>_t1=N` | the same for the tier-0 / tier-1 works unit only (e.g. `shards_nllb_t1=24`) |

Enabling geolocation (runs last in the projects chain, single process, spends the Mapbox budget; cached answers are free):

```bash
ENV=prod uv run snakemake -s orchestration/Snakefile --workflow-profile orchestration/profiles/slurm \
    core_v4_projects --config geolocation_max_requests=20000
```

If the budget runs out the CLI writes no `_SUCCESS`, the job fails with a missing-output error and assemble does not
run; rerun with a larger number. Without `geolocation_max_requests`, assemble is called with `--skip geolocation`.

Shard counts and GPU resources are in `rules/pipeline/core_v4/enrichment.smk` (`_CORE_V4_DEFAULT_SHARDS`). NLLB is sized from
the measured numbers (`src/enrichment/nllb_translator/README.md`: 1.3B distilled, CTranslate2 float16, beam 1, 13.3k source
tokens/s, 10.1 GB VRAM, 421 works/s end to end, ~37 A100-hours for 50M works): `gpu-test`, `gres=gpu:1`, **no `a100_80gb`
constraint** (10 GB is enough; DCH keeps its own 80 GB constraint), projects 4 shards x 6 h, works tier 0 6 shards x 4 h,
works tier 1 16 shards x 6 h, each about 3x the expected time so a slower card or longer texts still fit under the 12 h limit
(a timed-out shard resumes). The model is read from `data/models/nllb` through the download guard; compute nodes have no
internet, so download it once on the login node (`uv run python -m enrichment.nllb_translator.download`) before the first
GPU job, the rule sets `HF_HUB_OFFLINE=1`. The other numbers are still provisional.

### Sentinels

@ToDo
* we removed that but might to have a section for them here uff

