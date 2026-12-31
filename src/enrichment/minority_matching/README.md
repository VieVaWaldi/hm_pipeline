# Minority matching

Finds the minority groups of `minorities_raw` (from Wikidata, see `sources/dumps/minorities/`) that a text mentions.
`matcher.py` only knows texts and groups. The pipeline step is `pipelines/core_v4/enrichment/minorities.py`.

## Matching

- The keywords of a group are its name, its `search_keywords` and its terms in `manual_term_overrides.csv`. Groups marked in
  `titular_majority_overrides.csv` are left out.
- Case, accents and extra spaces don't matter, but a keyword must match as whole words and exactly. There is no typo tolerance:
  it turned "many people" into Manx people.
- Keywords of up to 4 letters only match capitalised: "Sami", not "sami" or "SAMI".
- A keyword of several groups gives all of them.
- `rules.yaml` holds the exceptions: `always_match` for short keywords that match in any case, `blocklist` for keywords that never match.

## Check the precision

```bash
uv run python -m pipelines.core_v4.enrichment.minorities --entity project --limit --review 20
```

This also writes `review-<shard>.csv` next to the results, with snippets for the most frequent keywords. Fill in its column `correct` by hand.
The log shows how many rows each of these keywords hit.
