"""Index settings and mappings of the five OpenSearch indexes.

Conventions: raw columns keep their DuckDB names (camelCase), derived fields are snake_case. Ids are strings (UBIGINT > signed long).
Only text users search is `text`; everything filtered/faceted is `keyword`; shown-only fields are `index: false`. `dynamic: strict`
everywhere, so a column added to an export SQL without a mapping fails loudly at load time.
"""

# works: 4 threads per query, more shards would mean more random reads on the HDD.
# projects: facet counts are only exact with a single shard, and ~8 GB fits in one.
PROD_SHARDS = {"works": 4, "projects": 1, "organisations": 1, "minorities": 1, "grants": 1}
# Autocomplete on project titles: 2 instead of 3 saves 1.5 GB but finds slightly fewer titles after 2 or 3 typed words.
TITLE_SHINGLE = 3

# best_compression makes fetching 2,000 docs 8 times slower, so indexes the api fetches in bulk use the default codec.
# works are fetched 10-20 at a time, there a smaller index matters more: more of it fits in the page cache.
CODEC = {"works": "best_compression"}


def settings(shards: int = 1, refresh: str = "30s", codec: str = "default") -> dict:
    return {
        "number_of_shards": shards,
        "number_of_replicas": 0,
        "refresh_interval": refresh,
        "codec": codec,
        "merge.scheduler.max_thread_count": 1,  # the VM has an HDD
        "translog.flush_threshold_size": "1gb",
        "analysis": {
            "filter": {"en_stem": {"type": "stemmer", "language": "light_english"}},
            "analyzer": {
                # searched prose (title, summary, keywords): folded + light stemming
                "hm_text": {"type": "custom", "tokenizer": "standard", "filter": ["lowercase", "asciifolding", "en_stem"]},
                # names / acronyms: folded, no stemming
                "hm_name": {"type": "custom", "tokenizer": "standard", "filter": ["lowercase", "asciifolding"]},
            },
        },
    }


KW = {"type": "keyword"}
KW_STORED = {"type": "keyword", "index": False, "doc_values": False}  # only shown, never searched/aggregated
TEXT = {"type": "text", "analyzer": "hm_text"}
NAME = {"type": "text", "analyzer": "hm_name"}
TEXT_KW = {"type": "text", "analyzer": "hm_name", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}
INT = {"type": "integer"}
DBL = {"type": "double"}
BOOL = {"type": "boolean"}
DATE = {"type": "date"}
OBJ_OFF = {"type": "object", "enabled": False}                      # kept in _source only
RANK = {"type": "rank_feature"}                                     # must be > 0, the export writes NULL for 0


def sayt(max_shingle_size: int = 3) -> dict:
    """search_as_you_type autocomplete field (adds prefix + shingle subfields)."""
    return {"type": "search_as_you_type", "analyzer": "hm_name", "max_shingle_size": max_shingle_size}


def projects(title_shingle: int = TITLE_SHINGLE) -> dict:
    return {
        "dynamic": "strict",
        "properties": {
            "id": KW, "openaireId": KW_STORED, "grantId": KW, "doi": KW_STORED,
            "title": {**TEXT, "fields": {"sayt": sayt(title_shingle)}},
            "acronym": {**NAME, "fields": {"sayt": sayt(3), "keyword": {"type": "keyword", "ignore_above": 64}}},
            "summary": TEXT, "keywords": TEXT, "subjects": KW_STORED,
            "websiteUrl": KW_STORED, "callIdentifier": KW,
            "startDate": DATE, "endDate": {**DATE, "index": False}, "year": INT,
            "openAccessMandateForPublications": {**BOOL, "index": False}, "openAccessMandateForDataset": {**BOOL, "index": False},
            "fundings": OBJ_OFF, "frameworkProgrammes": KW,
            "currency": KW, "funded_amount": DBL, "funded_amount_eur": DBL, "funded_eur_per_org": DBL,
            "is_translated": BOOL, "is_ch": BOOL,
            "pred": {"type": "float", "index": False, "doc_values": False},   # display only
            "minority_qids": KW, "pillars": {"type": "byte"}, "pillar_list": KW, "theme": KW,
            "topic_id": KW, "subfield_id": KW, "field_id": KW, "domain_id": KW,
            "org_ids": {**KW, "eager_global_ordinals": True},   # aggregated by experts / org network / funding map: build the global ordinals at refresh, not on the first query
            "org_names": {"type": "text", "analyzer": "hm_name", "norms": False},     # positions kept: phrase search on institution names
            "org_regions": KW, "org_countries": KW, "coordinator_ids": KW,
            "org_count": INT, "work_count": INT,
            "funder": KW, "programme": KW, "funder_names": KW, "funding_stream_ids": KW,
        },
    }


ORGANISATIONS = {
    "dynamic": "strict",
    "properties": {
        "id": KW, "openaireId": KW_STORED,
        "legalName": {**NAME, "fields": {"sayt": sayt(3)}},
        "legalShortName": {**NAME, "fields": {"sayt": sayt(3)}},
        "alternativeNames": {**NAME, "fields": {"sayt": sayt(3)}},
        "websiteUrl": KW_STORED, "countryCode": KW, "rorId": KW, "wikiId": KW_STORED,
        "pids": OBJ_OFF, "rorStatus": KW, "rorEstablished": {**INT, "index": False}, "rorTypes": KW,   # 'unknown' when empty
        "rorLocations": KW_STORED, "rorRelationships": KW_STORED,
        "geo": {"type": "geo_point"}, "geolocation_source": KW,
        "address_street": KW_STORED, "address_postalcode": KW_STORED, "address_city": NAME, "address_country": KW,
        "nuts3": KW, "region": KW,                                                                       # 'Unknown' when empty
        "name_key": KW,                                                                                  # groups duplicate institutions
        "project_count": INT, "work_count": INT, "dch_project_count": INT, "has_dch_project": BOOL, "total_funding_eur": DBL,
        "rank_projects": RANK, "rank_works": RANK, "rank_funding": RANK,
    },
}

WORKS = {
    "dynamic": "strict",
    "properties": {
        "id": KW_STORED,  # get-by-id / mget use _id; indexing the copy costs ~58 B/doc (~3 GB at 50M)
        "title": TEXT,
        "authors": {**NAME, "norms": False, "index_options": "positions"}, "author_count": {**INT, "index": False},
        "publication_date": {**DATE, "index": False}, "year": INT,
        "publisher": KW, "container_name": {**NAME, "norms": False},
        "open_access_color": KW, "best_access_right": KW, "language": KW,
        "citation_count": INT, "doi": KW,
        "pdf_url": KW_STORED, "landing_url": KW_STORED,
        "project_ids": KW, "organisation_ids": KW, "org_count": {**INT, "index": False},
        "is_ch_via_project": BOOL,   # any linked project is_ch, not a classification of the work itself
        "minority_qids": KW,         # union over the linked projects
    },
}

MINORITIES = {
    "dynamic": "strict",
    "_source": {"excludes": ["project_title_blob"]},   # the blob is searchable but never returned
    "properties": {
        "qid": KW, "merged_qids": KW,
        "group_name_en": {**TEXT_KW, "fields": {**TEXT_KW["fields"], "sayt": sayt(3)}},
        "countries": TEXT_KW, "source_class": KW, "population": DBL,
        "religions": TEXT_KW, "native_languages": TEXT_KW, "subclass_of": TEXT_KW,
        "part_of": KW_STORED, "diaspora": KW_STORED, "has_parts": KW_STORED,
        "ancestral_home": KW, "admin_territory": KW,
        "known_subgroups": {"type": "nested", "properties": {"name": NAME, "qid": KW}},
        "search_keywords": NAME, "has_subgroups": BOOL, "is_seed": BOOL,
        "project_count": INT, "dch_project_count": INT, "org_count": INT, "work_count": INT,
        "topic_ids": KW, "topic_counts": OBJ_OFF,
        "project_title_blob": TEXT,
    },
}

GRANTS = {
    "dynamic": "strict",
    "properties": {
        "id": KW, "funder": KW, "programme": KW, "action": KW,   # same facets as projects
        "description": {**TEXT, "fields": {"sayt": sayt(3)}},
        "funder_name": {**NAME, "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}},
        "jurisdiction": KW, "is_pseudo": BOOL,                    # is_pseudo: 'NONE::<funder>' = fundings without a stream id
        "project_count": INT, "dch_project_count": INT, "total_funded_eur": DBL,
    },
}


def mapping_for(name: str, title_shingle: int = TITLE_SHINGLE) -> dict:
    return {"projects": projects(title_shingle), "organisations": ORGANISATIONS, "works": WORKS,
            "minorities": MINORITIES, "grants": GRANTS}[name]


INDEX_NAMES = list(PROD_SHARDS)


def parse_shards(spec: str | None) -> dict[str, int]:
    """'works=1,projects=1' -> overrides on top of PROD_SHARDS."""
    out = dict(PROD_SHARDS)
    for part in (spec or "").split(","):
        if part.strip():
            k, v = part.split("=")
            out[k.strip()] = int(v)
    return out
