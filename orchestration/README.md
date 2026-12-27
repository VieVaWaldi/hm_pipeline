# Orchestration

Snakemake runs the pipeline. You ask for a target, Snakemake looks at which files are missing or outdated and runs only the
rules needed to build them.

```
orchestration/
├── Snakefile                  # settings and current default target
├── profiles/slurm/            # settings for runs on Draco w/ Slurm
└── rules/
    ├── api_runner/            # extract and load for API sources (arxiv, cordis, coreac)
    ├── dumps/                 # one file per dump (openaire, ror, minorities, oa_topics)
    ├── external/              # other (meta_heritage)
    ├── reports.smk            # one report per duckdb
    └── pipeline/core_v4/
        ├── core_v4.smk        # starting point and the targets
        ├── common.smk         # all --config options, file paths
        ├── transformation.smk # core_v4 snake logic
        ├── enrichment/        # one file per enrichment
        └── assemble.smk       # ... might remove ?
```

## Run it

Always from the repo root. Add `-n` for a dry run, it only shows what would run.

```bash
# Laptop: small sample, without the enrichments that need a GPU
ENV=dev uv run snakemake -s orchestration/Snakefile --cores 8 core_v4 --config limit=500 skip=nllb,dch

# HPC: Snakemake submits every step as a Slurm job
ENV=prod uv run snakemake -s orchestration/Snakefile --workflow-profile orchestration/profiles/slurm core_v4
```

## Core_v4

Currently, the latest pipeline version.

### Targets

Running a target also runs everything it depends on, if work needs to be done.

| target | what it does |
|---|---|
| `core_v4_raw_extraction` | downloads the sources |
| `core_v4_raw_loading` | loads every source into its own duckdb |
| `core_v4` | builds & enriches projects and works duckdbs from the sources |
| `core_v4_all` | `core_v4_raw_loading` and `core_v4`, the default |

* Missing sources are built automatically, so `core_v4` alone is enough on an empty machine.
* All targets except the extraction also write reports to `reports/`.
* Any rule can be a target too, for example `core_v4_assemble_projects` for projects only.
* Serving is not a rule yet, see [EXPORT_README.md](../src/pipelines/core_v4/serving/EXPORT_README.md).

**Checklist:**
* [ ] Download and place `oa_topics` CSV
* [ ] Download and place OpenAIRE `.tar` files, because its download rule only unpacks them.
* [ ] Download NLLB model
* [ ] Copy trained BERT model from [heritage_ml](https://github.com/VieVaWaldi/heritage_ml)

### How core_v4 is built

```mermaid
flowchart TD
    openaire[OpenAIRE] --> transformation
    ror[ROR] --> transformation
    cordis[Cordis] --> transformation
    transformation[transformation: merge the sources] --> nllb[nllb: translate to English]
    transformation --> regions[regions, geolocation: organizations only]
    nllb --> topics --> theme
    nllb --> minorities
    nllb --> pillars
    nllb --> dch
    theme --> assemble
    minorities --> assemble
    pillars --> assemble
    dch --> assemble
    regions --> assemble
    assemble --> projects[(projects duckdb)]
    assemble --> works[(works duckdb)]
```

* Projects and works go through the same steps, projects first.
* Enrichments run in parallel shards and write parquet files. When all shards of one are done, it gets a `_SUCCESS` file.

The exact graph of all rules, as Snakemake sees it:

```bash
uv run snakemake core_v4 -s orchestration/Snakefile --rulegraph | dot -Tpng > dag.png
```

### Options

Added as `--config key=value key=value`. The full list is in [common.smk](rules/pipeline/core_v4/common.smk).

| option | effect |
|---|---|
| `limit=500` | sample of 500 projects, works and organizations, written to separate `_limit` files |
| `skip=nllb,dch` | leaves out these GPU enrichments |
| `geolocation_max_requests=20000` | turns geolocation on, with this Mapbox budget. It costs money, so it is off by default. |

With `limit` it is normal to end up with no works: works without a link to a project or organization are dropped, and the sample
is not linked. @ToDo: This ll change after the refactor

### Run something again

**A source:** Snakemake cannot know that new data is available online, so you have to ask for it.

```bash
... core_v4_raw_loading --forcerun extract_source      # API sources, continues from the last date
... core_v4_raw_loading --forcerun load_openaire_dump  # after replacing the files of a dump
```

**A step after a code change:** Snakemake does not notice changes in `src/`. Everything that depends on the step runs again too.

```bash
... core_v4 --forcerun core_v4_transformation
```

Enrichments then only process rows they have not done yet.

**An enrichment from scratch:** delete its old results first. For `nllb` and `minorities` also delete `<name>/seen/<entity>`,
otherwise each shard deletes its own part of it while other shards may be reading, which can crash them.
The path after `--forcerun` has to be absolute.

```bash
rm -r data/enrichment/core_v4/pillars/project
... core_v4 --forcerun $PWD/data/enrichment/core_v4/pillars/project/_SUCCESS
```

On Draco `data/` is under `/work/lu72hip` instead of the repo.

**Without the Slurm profile** on Draco, add `--rerun-triggers mtime params input software-env`. Otherwise a changed rule text is
enough to rebuild the 370 GB OpenAIRE staging.

### Words you will see in the rules

* `ancient(file)`: the file must exist, but a newer version of it does not trigger a rerun. Used for things that only set the order.
* `temp(file)`: Snakemake deletes the file once nothing needs it any more.
* `localrule`: runs where Snakemake itself runs, not as a Slurm job.
