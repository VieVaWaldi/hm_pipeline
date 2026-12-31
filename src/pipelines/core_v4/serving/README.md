# core_v4 serving

Turns the core_v4 DuckDB into Parquet files and loads them into OpenSearch for the website.

```
cluster: DuckDB --export.py--> Parquet --rsync--> laptop --rsync--> VM --load.py--> OpenSearch
```

The cluster and the VM can't reach each other, so the files go over the laptop.

**Right now `export.py` only runs on the old single file** with all tables in it. It can't read the two files that the
pipeline writes now (projects and works) yet.

| index | one document per | shards |
|---|---|---|
| `projects` | project, with its organisations, topic, funding and minorities | 1 |
| `organisations` | organisation, with counts and funding of its projects | 1 |
| `works` | work, without abstract, with the ids of its projects and organisations | 4 |
| `minorities` | minority group, with counts and titles of its projects | 1 |
| `grants` | funding stream, for example `EC::H2020::RIA`. Derived from the projects. | 1 |

The export also writes `api/topics.json` and `api/publishers.json` (the 3,000 largest publishers). They are not indexes,
the api of the website keeps them in memory.

* `sql/`: what goes into each document, one file per index. The two numbered files run first and hold what the others share.
* `mappings.py`: index settings and mappings.

## 1. Export

Needs only the small `serving` dependency group. On a machine that also has the full environment, set
`UV_PROJECT_ENVIRONMENT=.venv-serving` first, otherwise uv removes the other packages from `.venv`.

```bash
uv run --frozen --only-group serving python src/pipelines/core_v4/serving/export.py \
    --db <core_v4.duckdb> --out data/serving_export --works-chunks 10 \
    --memory-limit 120GB --threads 16 --temp-dir <folder with space>
```

* On the cluster run it as a Slurm job, not on the login node. 50M works took 9 minutes and 40 GB of memory.
* Try it first with `--works-sample 1000` (every 1000th work) and another `--out`.
* Files that exist are skipped. After a change in `sql/` use `--force` or a new `--out`.

## 2. Copy

```bash
rsync -av --partial <cluster>:<repo>/data/serving_export/ data/serving_export/
rsync -av --partial data/serving_export/ <vm>:serving_export/
```

Keep the copy on the VM, the indexes can be rebuilt from it.

## 3. Load

Run it on the VM, because OpenSearch only listens on localhost there. The VM has a slow HDD that the website also uses, so load at a
quiet time.

```bash
export NO_PROXY=localhost,127.0.0.1 no_proxy=localhost,127.0.0.1   # the shell has a proxy, local calls must not use it
export OPENSEARCH_USERNAME=... OPENSEARCH_PASSWORD=...
cd src/pipelines/core_v4/serving

# small indexes first, the website can use them while works load
uv run --frozen --only-group serving python load.py --parquet ~/serving_export --only organisations,minorities,grants,projects

# works take hours: run them in tmux
uv run --frozen --only-group serving python load.py --parquet ~/serving_export --only works
```

* **Before a big load turn off the audit log** of the security plugin, it writes gigabytes per day. Either
  `PUT _plugins/_security/api/audit/config` with `{"enabled": false}` (no restart, not tested on the VM) or
  `plugins.security.audit.type: noop` in `opensearch.yml`. Old `security-auditlog-*` indexes can be deleted.
* **Interrupted:** run the same command again, finished files are skipped. The state is in `<parquet>/.load_state/`.
* **Replace an index:** `--recreate` deletes it first, so the website has no data until the load is done.
* **Replace without downtime:** `--suffix _v2` builds `works_v2` and then switches the alias `works` to it. This fails if `works` is
  a real index and not an alias.
* At the end the loader merges the segments, which is slow on the HDD (`--no-forcemerge` skips it), and compares the number of
  documents with the Parquet files. It exits with an error if they differ.
* After a reboot of the VM the first queries can take up to 30 seconds, until the index files are in memory.

| problem | fix |
|---|---|
| `strict_dynamic_mapping_exception` | a column of the export is missing in `mappings.py`: add it, then `--recreate` |
| `index exists but there is no load state` | the index comes from another load: `--recreate` |
| status 429 or timeouts | `--threads 2` or `--chunk 500` |

## Why it is built like this

* **Ids are strings**, because our ids are larger than the biggest `long` of OpenSearch.
* **Links are stored in the works** (`project_ids`, `organisation_ids`). A project only has a count, some have thousands of works.
* **`is_ch_via_project` and `minority_qids` of a work come from its projects.** They say nothing about the work itself.
* **Funding per organisation** is the amount in EUR, split equally over the organisations of the project. The exchange rates are fixed
  (18 September 2026), so amounts are approximate. Currencies without a rate and amounts over 1 billion EUR become NULL.
* **Duplicate organisations** share a `name_key` (name and country), the api uses it to group them.
* **Text is cleaned in the export** (`hm_clean`), because titles contain HTML tags and entities that are escaped up to three times.
* **`is_ch` can't be computed from `pred`**, some projects are flagged below the usual threshold. `pred` is only for display.
* **Facet counts are only exact with one shard**, that is why projects have one. Facets on works need a high `shard_size`.
* **Funding streams without an id** become one grant per funder, `NONE::<funder>`, so every project with funding can be filtered by grant.
