# core_v4 enrichment

Enrichments do not copy or write the staging duckdb. Each one reads the trimmed
staging file **read-only** and writes its results to **side parquet files keyed
by id**. That makes them independent of each other, shardable across nodes
(`--shard I/N`) and resumable. Phase 3's assemble step builds the final tables
from the side outputs and applies the "overwrite the original text" rule.

## Dependency graph

```
staging ─▶ nllb ─▶ topics ─▶ theme   (topics: projects)
                └▶ minorities
                └▶ pillars
                └▶ dch          (projects)
staging ─▶ language ─▶ english_works ─▶ dch, topics   (works, topics with the model built from the projects)
staging ─▶ regions
staging ─▶ geolocation   (runs last: it spends the Mapbox budget)
```

Text enrichments read `COALESCE(text_en, original)` through `text_sources.py`,
which refuses to run before NLLB is complete (`--allow-untranslated` overrides).

## Side outputs

`<enrichment_dir>/<name>/<entity>/part-<shard>-<n>.parquet`, plus `_SUCCESS`
when the output is complete (holding the staging fingerprint: see below). Paths come from `config/pipelines.yaml`
(`core_v4` / `core_v4_limit`). Column contract (`side_outputs.SCHEMAS`):

| name | entity | columns |
|---|---|---|
| nllb | project, work | id, field, text_en, src_lang (translated rows only) |
| nllb/seen | project, work | id, field, src_lang, translated |
| language | work | id, language (FLORES label, NULL if none), confidence: one row for every work |
| english_works | work | id, title, description (first 5,000 characters), subjects, container: English works only, in 60 files, newest first. Shard I of the works dch and topics reads file I. |
| topics | project, work | id, topic_id, score (works: English ones only) |
| theme | project, work | id, theme (sparse) |
| dch | project, work | id, is_dch, pred (works: English ones only) |
| minorities | project, work | id, minority_qid VARCHAR[] (sparse) |
| pillars | project, work | id, pillars UTINYINT (sparse) |
| geolocation | organization | id, lat, lon, geolocation_source (`mapbox` \| `mapbox_temporary`), confidence (`exact` \| `high` \| `medium` \| `street`) |
| regions | organization | id, region |

(The staging `organization.geolocation_source` column itself carries `ror`, `cordis` or `core_v2`, set by the
transformation; the geolocation side output only ever adds the two Mapbox values, and only where staging has none.)

`id` is the UBIGINT hash (values above int64 max; keep `uint64` in Arrow).
Pillars bitmask, lowest bit first: inclusive, sustainable, resilient, innovative, global.

### Writing

`side_outputs.SideOutput`: `begin()` (removes torn tmp files and a stale `_SUCCESS`), `write(table)`
(tmp file, then atomic rename; one part per call), `finish(stamp)` (this shard's marker; `_SUCCESS` once
all N shards have finished). Reading: `read_all(con)` / `read_all_sql()` (empty relation with the
schema when there are no parts), `done_ids_sql()` for resume anti-joins.

**Sparse outputs** (theme, minorities, pillars) only contain matched rows, so their own ids do not
say what was processed. Recompute them wholesale (pure SQL/CPU, cheap) or write a companion
`<name>/seen` output and resume from that.

## Reading rules

- One streaming Arrow cursor per run (`text_sources.text_batches`), no `OFFSET`, no `fetchall()`.
- Resume by anti-joining against the ids already in the side parquet (`exclude_ids_sql=out.done_ids_sql()`).
- There is no `ORDER BY` (too expensive on 50M rows): never rely on row order or offsets.
- Every CLI uses `cli.add_common_args` / `cli.resolve`: `--db`, `--limit` (dev sample paths), `--enrichment-dir`,
  `--test N` (dry run, no writes), `--shard I/N`, `--entity`, `--allow-untranslated`.

## Staging fingerprint

Side outputs are never cleared when staging is rebuilt (a rebuild with another sample size or dump leaves the old
rows behind), so every `_SUCCESS` records what it was computed against: `fingerprint.staging_stamp(con,
entity)` = `{n: row count, sum: sum of the ids, xor: xor of the ids}`, one scan of the `id` column (cheap for 50M works),
order independent. Each enrichment computes it at the start of its run and passes it to `SideOutput.finish(stamp)`; the shards of one output
must agree or the output never completes (`ShardStampMismatch`); the Snakemake `core_v4_success` rules stamp too. Assemble
compares it with the current staging and fails with a clear message on a mismatch unless `--allow-stale name1,name2` is passed
(`--allow-stale nllb` keeps cached translations of a rebuilt staging for rows whose id still exists: READ_ASSEMBLE.md
explains the risk). An empty marker (older run) counts as stale. Not covered: same ids, changed text.

## Text fields

| entity | fields (the `field` value in `nllb`) |
|---|---|
| project | title, summary, acronym, keywords, subjects |
| work | title, description (`descriptions[1]`), subjects, container (`container.name`) |

## Country codes

Every step normalises country codes through `common.countries` (`normalize_country`,
SQL: `register_country_macro(con)` gives `norm_cc(c)`), built from Phase 1's `COUNTRY_MAPPING`
(EL→GR, UK→GB, YU/CS→RS, ..., EU/ZZ→NULL; XK kept).

## Modules

- `side_outputs.py`: `SideOutput`, `Shard`, `SCHEMAS`, `PILLARS`, completion markers and stamps
- `fingerprint.py`: `staging_stamp`, `same`
- `text_sources.py`: `text_sql`, `text_batches`, `open_staging`, NLLB gate
- `cli.py`: shared flags and path resolution

Tests: `ENV=dev uv run pytest tests/pipelines/core_v4/enrichment`
