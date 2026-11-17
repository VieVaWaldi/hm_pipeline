# Funding opportunity → OpenAlex topic mapping (experiment)

Not prod code — a quick test of an idea: can we map **funding opportunities** (not just projects)
onto the same OpenAlex topic taxonomy (4,516 topics) that core_v4 already maps projects to 1-to-1,
so we can answer "which existing/past projects are relevant to this open call?"

Projects map 1-to-1 to their best topic. A funding opportunity's text is much broader than a single
project's, so here we classify it **top-k** instead and look at several candidate topics per
opportunity, each with a handful of the latest matching projects.

## TL;DR: the data provider

[EU Funding & Tenders Portal](https://ec.europa.eu/info/funding-tenders/opportunities/portal/screen/home)
is the European Commission's single official portal for finding and applying to EU-funded grants and
tenders (Horizon Europe, Digital Europe Programme, Erasmus+, etc.). **SEDIA** is the name of its
search backend/API (originally built for Horizon 2020, still used for the current portal). It's a
public, read-only search endpoint — `apiKey=SEDIA` is a public demo key baked into the portal's own
front-end, not a secret.

## The API recipe (and its one gotcha)

```
POST https://api.tech.ec.europa.eu/search-api/prod/rest/search?apiKey=SEDIA&pageSize=50&pageNumber=1
```
multipart/form-data body, two parts:
- `text`: the search string (`***` = match all). **Must** carry `Content-Type: application/json` on
  the part, but the body itself is the literal plain text, *not* JSON-encoded (e.g. body is `***`,
  three bytes — not `"***"`). Sending it as a plain form field without that header, or JSON-encoding
  the value, both silently break: the former 500s ("An internal error occurred", no further detail),
  the latter is accepted but the filter is then ignored and/or the term comes back literally quoted.
- `query`: an Elasticsearch-style filter, body = the real JSON, also with `Content-Type: application/json`:
  ```json
  {"bool": {"must": [
    {"terms": {"type": ["1"]}},
    {"terms": {"status": ["31094501", "31094502"]}},
    {"terms": {"language": ["en"]}}
  ]}}
  ```
  - `type: ["1"]` — Horizon Europe **topics** (the actual funding opportunities). Left out `"2"`
    (tenders) and `"8"` (parent calls): both lack the `descriptionByte` field this experiment needs.
  - `status: ["31094501", "31094502"]` — forthcoming / open (not closed).
  - `language: ["en"]` — without this, every topic comes back once per translation.

`fetch_funding_opps.py` has the working `requests` version of this (`files=` with explicit
per-part content types).

## The three text variants

Each topic's `descriptionByte` is HTML with labeled boilerplate sections — `Expected Outcome:`,
`Scope:`, sometimes `Expected Impact:`, `Technology Readiness Level...`, etc. `Scope` is where the
actual content-specific text lives; the rest is mostly generic framing. We test three ways of
building the classifier input text, to see how much the boilerplate helps or hurts:

1. `title_scope` — title + Scope only (the lean, low-boilerplate variant — primary focus first)
2. `title_scope_outcome_impact` — + Expected Outcome + Expected Impact
3. `all` — title + the full stripped description + destination text + keywords (everything)

## How to run

```bash
# 1. Pull 50 open/forthcoming EN topics from SEDIA -> funding_opps_raw.json
uv run python -m experiments.funding_topic_mapping.fetch_funding_opps --n 50

# 2. Map each one (all 3 variants, top-5 topics each) + latest matching projects -> mapping_result.json
uv run python -m experiments.funding_topic_mapping.build_mapping

# tests
uv run pytest src/experiments/funding_topic_mapping/
```

Reuses, unchanged: the existing TF-IDF model at
`data/enrichment/core_v4_limit/topics/tfidf_model.pkl`, the `oa_topics` taxonomy CSV, and the local
Parquet project export at `data/serving_export/projects/` (no need for the full HPC-side dataset for
this test — the local export already carries every project's `topic_id`).

One small addition to prod code to support this: `TfidfTopicClassifier.classify_batch_topk(items, k)`
in `src/enrichment/topic_modelling/classifier.py` — same similarity computation as the existing
`classify_batch`, returning the top-k matches per text instead of only the best one. Existing methods
are untouched.

## Status

- [x] Confirmed the SEDIA API recipe, pulled 50 real open/forthcoming topics.
- [x] Mapped all 50 through all 3 variants, top-5 topics each, with sample matching projects.
- [ ] **Qualitative review (next step, together):** read through `mapping_result.json` — for a
      sample of ~15 opportunities, do the predicted topics make sense, does one variant clearly
      beat the others, and do the "latest matching projects" look like real prior art for that
      call?

## Open questions for the review

- Does `title_scope` (least boilerplate) actually do as well as `all` in practice, or does the
  extra text in `all` help disambiguate vague scopes?
- Is top-5 the right k, or do good matches cluster in the top-2-3 with the rest being noise?
- `latest_projects_for_topic` currently just takes the k nearest topic matches independently, with
  no minimum score — worth deciding a score cutoff once we've seen real examples of where it breaks
  down.
