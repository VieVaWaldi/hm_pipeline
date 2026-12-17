# Notes for my understanding & the Refactor

Remove this before commiting the refactor. 
In this document I ll note down decisions for the refactor, that we ll gain from now going through this repo and understanding it again.
@Claude, DO NOT edit this document.

The refactor currently (meaning this plan may change) will have these steps:
* [x] Understand and map the codebase
* [x] fix/ clean uv sync
* [x] make it locally limit runnable
* after that refactor
  * [ ] snakemake clean up refactor as one PR
    * can reports be streamlined, simplified?
    * i feel like core_v4 should have its own all rule thats just called in Snakefile
    * Generate actual DAG img with snakemake
  * then start looking at all sources and whether there are code duplicates/ smells etc
  * Go from / to src/ to core_v4/ and clean up individual files -> local test run after each
  * ci/cd pipeline, llm/human workflow and testing strategy
* -> Idempotency & Atomicity (using transactions), i am not using either so far

## root [x] DONE FOR NOW

(You might have to repeat some of those removals for draco)

* [ ] README.md
  * [ ] simplify orchestration and point to orchestration readme
* [x] .venv and .venv-serving 
  * [x] fix uv sync locally 
  * [x] can remove .venv-serving here
  * [x] readme needs to know about serving for the VM
* [ ] .config -> leave for now; read & maybe trim later
* [ ] data/
  * [ ] cache/ -> stores mapbox queries; rename; search for "data/cache/"
  * [ ] logs/ -> maybe should be its own top level .gitremoved folder?; maybe need to refactor and use plain snakemake for logs idk; LIKE do i even need custom logs, snakemake always has the log i need when a run files, right???
  * [ ] models/ -> tidf and bert (and nllb?) -> maybe move? maybe data is not a good name anymore lol idk; better name as well? eg enrichment_models
  * [x] pile/
    * [x] data/pile/core_v2_geolocation -> check not used, then remove; looks like duplicate to data/pile/core_v2_geolocation/core_v2_geolocations.duckdb 
  * [ ] serving_*/ -> later put in data/serving/; check if _proto and export_sample still needed; serving_logs should be handled like all other logs
* [x] fixes/ -> integrated so can be removed
* [ ] infra/ -> no changes needed, keep; clean its comments later
* [x] reports/ -> no changes needed, keep
* [x] rmme/ -> remove AFTER understanding core_v4, as it may have some information that helps understanding core_v4
  * [x] move claude_investigation to src/pipelines/core_v4/investigation/core_v4_preparation
* [ ] tests/ -> decide later what to do with testing and where
* [x] .python-version/ -> uv convention, keep!

## orchestration/

* [ ] SIMPLE -> note down current core_v4, then simplify, thats the new readme and snakefiles
* [ ] so many errors because wrong import or something
* [ ] only need core_v4, most of the rest can be removed
* [ ] .snakemake/ & orchestration/.snakemake -> 2 repos which are run results, remove em and document one definitive place to run snakemake from
* [ ] README.md -> Too long, simplify
* [ ] Snakefile -> clean up comments and unused code
* [ ] orchestration/envs -> can probably be deleted
* [ ] rules/ -> puh idk -> investigate and clean later
* [ ] src/sources/dumps/minorities -> more files than expeceted, check out later and see if can refactor/ streamline
* [ ] can reports be included simpler?
 
## src/

### src/sources/

* [ ] Some uncommented code, not working imports etc but looks mostly good 
* [ ] src/sources/apis -> seems to still be using sqlalchemy instead of duckdb?
* [ ] src/sources/dumps/openaire/loader.py worth thinking about wether also importing citations is what i want, i can still exclude them for serving
* [ ] open aire downloader broken, but also its a big ass dump we get every 6 months hmm

### src/experiments/

* [ ] throw away analysis code anyway -> ignore for now

### src/common

* [ ] nothing poking my eye, but didnt check folders; 
* [ ] feel like in the refactor, according to the rule of 3 we ll hopefully find functions that make sense to move to common 
* [ ] should probably trace code from /common later in refactor; some like countries.normalize_countries seems to be only used in tests
* [ ] LOTS of not working imports
* [ ] why the fuck is src/common/search/index_duckdb_table.py#index_duckdb_table_opensearch only used by source minorities.

### src/enrichment

* [ ] uff, looks good enough from the top but needs some cleaning and seeing whats used whats dead etc
* [ ] src/enrichment/topic_modelling/classifier.py#normalise_text and probably different examples is stuff that should be in common/sanitizers i feel; NO, it uses _nlp
* [ ] nllb_translator/ -> is the big one that needs some inspection later
* [ ] src/enrichment/geolocation/geocoder.py -> might wanna split into multiple files
* [ ] bug: regions.py/geolocation.py don't guard finish() behind limit is None like the other 5 enrichment stages do. A --limit run will write _SUCCESS for those two anyway

### src/pipelines/

* [ ] core_v2 and core_v3 kept for documentation only, they are not used anymore

### src/pipelines/core_v4/

* [ ] Cordis is loaded into postgres, not duckdb -> thats a mistake
* [ ] no reason to throw away citations and works at this steps -> only exclude them at serving
* [ ] In assemble dont overwrite text cols with nllb translations but append them as a new column, right? could be too much data for works hmm
* [ ] depending on the duckdb sizes we might not need the split and merge, could be unncessary complexity
* [ ] src/pipelines/core_v4/build_sample_fixture.py is totally overkill and i might just delete it
* [ ] src/experiments should go to src/pipelines/core_v4/experiments as all these experiments depend on core_v4
* [ ] for no complexity limit purge src/pipelines/core_v4/transformation.py, function _define_sourcesl, it respects FKs

### heritage_ml

* do training there, make it a proper repo with structure n shit ay. WHERE data generation script, probably also heritage_ml -> script in ml_heritage!

---

## More unsorted notes coming up

* minorities_raw.duckdb (default path is hardcoded to /work/lu72hip/) in src/pipelines/core_v4/merge_single.py -> BAD
* bug: ( i am too tired to read this, its oa_topics not running ot something), assemble.py only requires oa_topics_raw.duckdb when --entity project (line 420: if entity == "project": — the work-entity assemble runs never check for it at all).
  * Real fix, for whenever (this one is a Snakefile edit, so flagging rather than just doing it): add DUMP_PATHS["oa_topics"]["path_duck"] to core_v4_assemble_projects's input:
  * ... list in assemble.smk:44-47, so Snakemake always builds it before assembling projects instead of relying on it already being there. Say the word if you want that done now or just noted.
* not sure about this: "Real fix, for whenever (this one is a Snakefile edit, so flagging rather than just doing it): add DUMP_PATHS["oa_topics"]["path_duck"] to core_v4_assemble_projects's input: list in assemble.smk:44-47, so Snakemake always builds it before assembling projects instead of relying on it already being there."

---

Here is an investigation from claude, which all sound valid to me.

1. Fix the regions.py / geolocation.py --limit bug — real correctness bug, cheap fix.
   5 of 7 resumable enrichment stages guard finish() behind limit is None (so a partial/test run doesn't get marked complete). regions.py:74-75 and geolocation.py:145-146 don't — a --limit N run writes _SUCCESS anyway, and every later full run silently believes that stage is done, skipping the rest of the data with no error. This is the only actual data-loss-shaped bug found across all four investigations. Fix: copy the same guard the other 5 stages use, add a test like test_topic_modelling.py:80's partial-run assertion.

2. Un-mislabel pipelines.core_v3.resources before touching core_v3 — blocks your own refactor plan.
   transformation.py, assemble.py, and enrichment/topic_modelling.py all import add_resource_args/apply_duckdb_limits/DUCKDB_MEM_HEADROOM_MB from pipelines/core_v3/resources.py, whose own docstring calls it core_v3-specific. Your PRE_REFACTOR_INVESTIGATION.md already says "core_v2 and core_v3 kept for documentation only, not used anymore" — that's not true for this module. If core_v3 gets archived/deleted in a later refactor step before this is caught, core_v4 breaks. Move those three symbols to common/ first.

3. Delete serving/prototype/ (after a 2-minute triage) and its committed log files.
   Diffed against serving/export/: prototype's queries.py/mappings.py/load.py/export.py are strict subsets of export's versions — fully superseded, confirmed by PROTOTYPE_REPORT.md itself saying its findings are "reflected in the code" of export. Decide only whether ablate.py/measure.py/synth_works.py (no export/ equivalent) are worth porting, then delete the directory. Also delete last_run.txt/last_sizes.txt — committed stdout dumps from one run, already stale.

4. Fix the fragile string-surgery in transformation.py:322-330.
   Builds a SQL clause, then does .replace('countries', 'w.countries') on the already-built SQL text — works only because "countries" happens to appear exactly once. Silent-corruption risk on any future edit that reuses that word nearby. Cheap fix: build the clause with an explicit flag instead of post-hoc string substitution.

5. Add tests for merge_single.py and export_min.py, especially export_min.py's select_ids.
   These, plus build_sample_fixture.py, are the only core_v4 files with zero tests. export_min.py's ~100-line graph-sampling procedure (lines 60-182) is currently correct only by virtue of its runtime verify() self-check — nobody would catch a regression until a dev noticed bad sample data downstream. build_sample_fixture.py is lower priority (it's a fixture generator, implicitly exercised by whatever uses its output).

6. Normalize hardcoded paths.
   merge_single.py:30 and export_min.py:36-38 hardcode absolute cluster paths instead of going through common.config.pipelines.get_pipeline_paths() like assemble.py does — portability nit, mechanical fix.

7. Small, cheap stragglers (any order, low cost):
- transformation.py main() only catches RuntimeError, but build() raises plain ValueError for a bad --work-cap — raw traceback instead of a clean CLI error; untested. One-line fix.
- SERVING_DESIGN.md §5 is stale (still says the corpus filter has "no effect on works," reversed by decision D4) — already flagged in PROTOTYPE_REPORT.md, just never applied.

Nits, not worth doing now (rule-of-three not yet met, or genuinely low value): the triplicated "pick one match per org" SQL pattern in transformation.py (3 copies, tie-break logic genuinely differs each time); geolocation.py's two same-named-but-different dry_run concepts; run vs run_entity naming inconsistency across enrichment stages; the small _discard/tmp-rename/verify() pattern repeated across assemble/merge_single/export_min (3 call sites — right at the "maybe" threshold, I'd leave it until a 4th shows up).

What I'd explicitly protect from refactor churn: assemble.py and its tests, transformation.py's test suite, and the cli.py/side_outputs.py/text_sources.py/fingerprint.py shared plumbing in enrichment/ — these are the load-bearing, well-built core. The investigation/ folder needs no changes at all.

---

Here is one full example path i went through, which helps tremendously with refactoring core_v4, already gave me good ideas

* atomicity and idempotence missing mostly everywhere except at the start i think
* too many comments and not needed edge cases

1. Source ingestion
- src/sources/dumps/openaire/loader.py — loads OpenAIRE dump's project table (~3.7M rows) raw into openaire_raw.duckdb. This is where project rows originate — nothing downstream adds new project rows, only columns.
  - comments, extra mem specification should be moved up?
- src/sources/dumps/openaire/staging.py (--target v4) — sanitizes + hashes ids → openaire_staging_v4.duckdb. Defines the project schema core_v4 inherits.
  - no main safe guard, v3 edge case can go away, comments, mem specification
- src/sources/apis/cordis/extractor.py + loader.py (+ orm_model.py) — separately pulls the CORDIS "full_projects_no_pdfs" query via common/api_runner, loads into Postgres (SQLAlchemy ORM, not DuckDB). A later dump step (not yet traced) exports this to cordis_full_projects_no_pdfs_raw.duckdb for ATTACH. Cordis never contributes project rows — only enriches organization/relation via grantId/DOI match.
  - should be duckdb not postgres, remove sql alchemy from project
- src/sources/dumps/ror/loader.py — raw ROR dump → duckdb, feeds organization only.
  - no main safe guard

2. Merge → staging (core_v4_transformation rule)
- src/pipelines/core_v4/transformation.py — copies project whole from openaire staging (unlike work, which gets trimmed to work_cap). Merges ROR + Cordis columns into organization/relation; project table itself picks up no new columns here, it's just the join key.
  - too much comments, dont cap works (remember that logic and maybe use it in serve), limit can be simlipfied (no extra logic just plain cut off)
  - src/pipelines/core_v4/READ_TRANSFORMATION.md looks reasonably sized but i havent read it
  - i havent read through most of the file)

3. Enrichment — each writes its own parquet side-output under <enrichment_dir>/<name>/project/, gated by a _SUCCESS marker (fingerprinted to staging). Text chain order: nllb → topics → theme, plus minorities/pillars/dch in parallel:
- enrichment/nllb_translation.py — translates non-English title/summary → text_en.
- enrichment/topic_modelling.py — TF-IDF best OpenAlex topic (model built once over translated project text).
- enrichment/theme.py — pure SQL, best topic → Economy/Tourism.
- enrichment/minorities.py — Aho-Corasick match of minority groups in title/summary/keywords/subjects.
- enrichment/pillars.py — regex bitmask of 5 thematic flags.
- enrichment/dch_classification.py — BERT P(is cultural heritage).
- (Organization side, needed for the project to be servable) enrichment/regions.py + enrichment/geolocation.py.
  - looks good for now, havent gone deep in the code; gotta poke here deeper once we get there

4. Assemble (core_v4_assemble_projects rule)
- src/pipelines/core_v4/assemble.py --entity project — joins staging (project/organization/relation) with every enabled side-output above → core_v4_projects.duckdb (project, organization, relation, topic, relation_topic). Text columns get overwritten with NLLB translations here.
  - looks good from the top; again i didnt go too deep here
  - looks like a lot of arguments, maybe later i can find unnecessary complexity

5. Combine + serve
- src/pipelines/core_v4/merge_single.py — appends core_v4_projects.duckdb + core_v4_works_base.duckdb + minorities_raw.duckdb into one file.
  - minorities hmm, i think they shouldnt be their own thing but added to projects, depends on whats less complex
- src/pipelines/core_v4/export_min.py / serving/export/build_sample.py — dev-only small sample copies, not on the prod path.
  - both stupid; simplified limit must be enough; stuff should be able to run locally when i copy some raw data for open aire and cordis
- serving/export/export.py — final SQL export of the combined duckdb → projects.parquet etc. (applies minority override/exclude here).
  - didnt yet look too deep into the whole serving part
- serving/export/mappings.py — OpenSearch index mapping/settings for those fields.
- serving/export/load.py — bulk-loads parquet → OpenSearch index hm_projects.
- serving/export/queries.py — pure functions the API repo uses to query that index (not run by this pipeline).