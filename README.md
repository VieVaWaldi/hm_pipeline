# Heritage Monitor Pipeline

A data pipeline, data model and warehouse for the [Heritage Monitor](https://heritagemonitor.org/).

## Installation

Default Python version is 3.14 (pinned in `.python-version`; uv downloads it automatically if
it's not already on your machine).

```bash
# Install UV
curl -LsSf https://astral.sh/uv/install.sh | sh

# DEV/PROD: Creates .venv/ and installs the project
uv sync

# VM: Use this to install minimal dependencies
uv sync --frozen --only-group serving

# Fill in API keys; keep ENV=dev for local work
cp .env.example .env
```

## Orchestration

For targets, options and runs on Draco read: [orchestration/README.md](orchestration/README.md)

```bash
# Use -n for dryrun
# -p to print run steps
# --config limit=500 for a limit run
# --config skip=nllb,dch to skip GPU enrichments

# Run on DEV
ENV=dev uv run snakemake -s orchestration/Snakefile --cores 8 core_v4 --config limit=500 skip=nllb,dch

# Run on PROD
ENV=prod uv run snakemake -s orchestration/Snakefile --workflow-profile orchestration/profiles/slurm core_v4

# Reports for all duckdb files
uv run python -m common.report.generate_reports
```

## Tests

```bash
# Run all tests
ENV=dev uv run pytest

# Run the tests of one part
ENV=dev uv run pytest tests/pipelines/core_v4/enrichment
```

A test lives at the same path as its code, under `tests/`: `src/pipelines/core_v4/assemble.py` is tested by
`tests/pipelines/core_v4/test_assemble.py`.

## Prepare Enrichment Models

```bash
# Download NLLB Translation Model
uv run python -m enrichment.nllb_translator.download

# Bert DCH Classifier
# Get from ...
```

## Project Structure

```
infra/                             # standalone services for the pipeline (OpenSearch)
└── docker-compose.yml
orchestration/                     # Snakemake rules, no pipeline logic, see its README
config/
└── config.yaml                    # Snakemake-native config; parsed into typed pydantic-settings models in common/
src/
├── sources/          # bronze: extract+load, per source, canon-independent, split by access pattern
│   ├── apis/         # incremental, checkpointed, query-driven (arxiv, cordis, coreac)
│   ├── dumps/        # periodic bulk snapshots, no checkpointing (openaire, ror, openalex, minorities, oa_topics)
│   └── external/     # other (meta_heritage)
├── pipelines/
│   ├── core_v4/
│   │   ├── transformation.py  # silver: merges the sources into one staging duckdb
│   │   ├── transformation_steps/  # its larger steps: duplicate organizations, Cordis, core_v2 coordinates
│   │   ├── enrichment/        # gold: one script per enrichment, calls into src/enrichment/
│   │   ├── assemble.py        # gold: staging + enrichments → projects and works duckdbs
│   │   ├── serving/           # export for OpenSearch
│   │   ├── ml/                # training data for the DCH classifier
│   │   └── investigation/     # one-off analyses
│   ├── core_v3/         # Not runnable, kept for documentation
│   └── core_v2/         # Not runnable, kept for documentation
├── common/           # pydantic-settings config, db clients, file handling, requests, sanitizers
│   ├── api_runner/   # run_extractor.py/run_loader.py (IExtractor/ILoader defined in-file) + checkpoint_manager — only for sources/apis/
│   └── report/       # per-duckdb markdown data-profile reports, mirrors sources/pipelines under reports/
└── enrichment/       # reusable ML capabilities (llm, ocr, geolocation, science_classification, topic_modelling, crossref)
data/                 # pile/, checkpoints/ (cordis only), logs/, models/
reports/              # generated markdown data-profile reports, see src/common/report/
tests/                # mirrors src/

On Prod data/ lives in /work/.../
```

## The Pipeline Way

**ELT**: Load before you transform. Each stage below reads the previous stage's duckdb file
and writes its own; nothing mutates in place.

**Idempotence**: Every step of the pipeline has to ensure **idempotence** as to allow failures without cost,
and free backfills. Enrichment steps may violate that.

We follow the Medallion & CQRS Architectures:

**Medallion**, [learn More](https://www.databricks.com/blog/what-is-medallion-architecture):

1. Bronze: raw data loading/ingestion
2. Silver: Clean/ Merge/ Analyse/ Dedup
3. Gold: Aggregate & Enrich

**CQRS**, [learn More](https://martinfowler.com/bliki/CQRS.html):

1. Meaning core is in duckdb as a source of truth.
2. And we create versioned OpenSearch indices as task-based UIs, that are ready to be deployed

### High Level Overview

1. **Extract**: 
   * Download raw files (incremental sources) or bulk dumps (`sources/`).
2. **Load**:
   * Raw sources into duckdb, one file per source, no cross-source logic at all yet.
   * → **bronze**: clean, documented, per-source duckdb tables.
3. **Merge**: 
   * Source duckdbs → `core_vN_raw.duckdb`. 
   * Structural union only: every source's fields mapped into the unified core schema.
   * Duplicate entities from different sources still exist as separate rows at this point.
4. **Analysis**
   * Dedup/entity-resolution, applied on top of merge's output.
   * → `core_vN_processed.duckdb`. See below for how this actually works.
   * → **silver**: one row per real-world entity, structurally unified.
5. **Enrichment** (the ML steps) + **Model** (derived entities) → `core_vN_gold.duckdb`.
   * → **gold**: this is canon core_v4.
6. **Serve**: query gold core_v4 to build denormalized tables in OpenSearch,
   shipped to the webapp.

### Analysis stage, in detail

General process:

1. Preprocess: Normalize strings (org names, titles) so comparisons aren't tripped up by casing/punctuation.
2. Block: Cheap grouping so you're not comparing every org against every org (e.g. same country + first 3 chars of
   normalized name). This is what makes it tractable at your scale.
3. Compare: Fuzzy similarity within each block (Jaro-Winkler/Levenshtein on names, geo distance for orgs, date overlap
   for projects).
4. Match: Threshold or classifier decides which pairs are "the same real-world thing."
5. Cluster: Transitively group matched pairs into one canonical entity.

The analysis stage's output is not deduplicated data itself, it's a crosswalk table. Something like:

```
analysis.org_entity_map(source, source_id, canonical_org_id)
analysis.project_entity_map(source, source_id, canonical_project_id)
```

Applying that crosswalk: joining `core_vN_raw`'s rows against these maps to fold them onto the canonical id
is what actually produces `core_vN_processed.duckdb`. No matching logic itself in the merge step.

### Limit Runs

For faster testing the sources and core's are planned with **Limit Runs** (also known as Sampled Runs).
* Meaning only n (eg 500) rows per entity are loaded and processed in each step
* There probably wont be relations between entities (because there are too few rows)

→ Use **Limit Runs** to smoke test the pipeline, because all tables will still be filled and processed.
Even relations is an entity that has samples.

## Sources

All sources can be used independently, meaning if you just want to get data from one of the available sources, it is as
simple as (optionally) configuring the queries, entering the api keys as needed and running the extractor.
All sources have ORM models in SQL-Alchemy, meaning they can be loaded into any database.

Find more information about the specific sources in the [Source Documentation](sources/README.md).

## Database

* Duck DB (version): Source of truth DB for the core models (since core_v3)
* OpenSearch: For the webapp, takes denormalized tables from core data model, see [infra/docker-compose.yml](infra/docker-compose.yml). Talk to OpenSearch with http://localhost:9201
* Postgres: Not really used anymore

## Serve

Read [...wip...]().
