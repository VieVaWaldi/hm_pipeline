# ML Data Generation

Scripts in here generate data for the DCH classifier in the repo `heritage_ml`.

**Domain Shift:**
* We are working with `Works` (=Publications and more)
* and `Projects`

**Class Imbalance:**
* The prototype classifier suggests 0.5% of the literature is DCH
* We'll generate one dataset per strata and pad that with negative labels ratio during training as needed
* [ ] Negative sample labeling time can be decreased with LLM zero shot and identifying outliers?

## Data Generation: Stratified Sampling

* The data will be generated using strata for the mostly positive labels
* And random samples for the mostly negative labels 

### Random Samples
- [ ] WIP

Negative labels from random sampling.

### DCH-Works Venues/ Journals
- [x] Done

1. Find candidate venues in `strate_venues_select_candidates.py`
- Venue names are normalised, so spelling variants and conference editions count as one.
- A name must match at least one keyword concept and no excluded term.
- A venue needs at least 20 works, 10 of them with an abstract.
- Result venues in `keyword_candidate_venues.csv`

2. Draw the sample in `sample_strata_venue_works.py`
- Each venue gets one concept, the first match in this order: digital humanities, heritage, cultural objects, conservation, museum, libraries/archives, 3D documentation, archaeology.
- Works need a title, a date and an abstract of at least 200 characters.
- 125 works per concept (1,000 in total), spread over years, with venues taking turns.
- Result is `samples_concept_n125_seed42.csv`

3. Move data to `heritage_ml` and label it.

### [] DCH-Projects Venues/ Journals

### DCH Broad Keyword Query
- [ ] WIP

* Keywords: "digital" + "cultural" + "heritage"?

### DCH Open Aires subjects
- [ ] WIP

* not looked into this yet

### DCH Cordis Topics/ Calls
- [ ] WIP

* not looked into this yet

### Snowballing -> Using citations from accepted data
- [ ] WIP

* pipeline throws away citations rn, needs a pipeline rerun

## Manual Verification w/ Codebook

* Data will be labeled by hand using the codebook
* By LLMs using the codebook
* By LLMs without the codebook
* (Save model IDs, prompt version and raw response)

# ToDo

* [ ] min length per abstract, some have 3 characters only