# core_v4 assemble

Builds the two final duckdb files from the staging duckdb and the parquet outputs of the enrichments.
It only reads those and builds the file from scratch every time. If it fails, the previous file stays,
except with Snakemake, which deletes the old file before it starts the job.

| file | tables |
|---|---|
| projects | `project`, `organization`, `topic`, `relation` (project to organization), `relation_topic` |
| works | `work`, `citation`, `relation` (every row with a work in it), `relation_topic` |

## Run

Normally Snakemake runs it, see [orchestration/README.md](../../../orchestration/README.md). By hand:

```bash
uv run python -m pipelines.core_v4.assemble --entity project
uv run python -m pipelines.core_v4.assemble --entity work --mem-mb 128000 --threads 16
```

It stops when an enrichment is not finished (no `_SUCCESS`) or ran on a different staging. To build anyway:

| option | effect |
|---|---|
| `--skip nllb,dch` | does not read these enrichments, their columns get the defaults below |
| `--allow-unfinished dch` | only for works: uses the results that exist so far. Works without one count as not classified. |
| `--allow-stale nllb` | uses results from a different staging, matched by id. A text that changed under the same id keeps its old result. |

All other options: `--help`.

## Columns it adds

All columns of the staging are kept.

| table | column | default |
|---|---|---|
| project | `title`, `summary`: replaced by the English translation if there is one | the original |
| project | `is_translated`: true if any field was translated | false |
| project, work | `is_ch`, `pred`: cultural heritage or not, and how sure the classifier is (0 to 1) | NULL: not classified |
| project | `minority_qid`: list of Wikidata ids | `[]` |
| project | `pillars`: bitmask, lowest bit first: inclusive, sustainable, resilient, innovative, global | 0 |
| project | `theme` | NULL |
| work | `language_detected`, `language_confidence`: from title and description, for example `eng_Latn`. `language` is OpenAIRE's own label. | NULL |
| organization | `region` | NULL |
| organization | `geolocation`, `geolocation_source`: from Mapbox, only where the staging has none | as in the staging |

Only English works are classified and have topics.
