# works_linked_limit - Last updated: 15-12-2026

- **Path:** `data/duckdb/core/core_v4_limit_works_linked.duckdb`
- **Size:** 0.3 MB
- **Tables:** 3

## TL;DR

| Table | Rows | Columns |
|---|---|---|
| relation | 0 | 9 |
| relation_topic | 0 | 5 |
| work | 0 | 30 |

## **relation** - 0 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| source | UBIGINT | 0 (0%) |  |
| sourceType | VARCHAR | 0 (0%) |  |
| target | UBIGINT | 0 (0%) |  |
| targetType | VARCHAR | 0 (0%) |  |
| relType | STRUCT("name" VARCHAR, "type" VARCHAR) | 0 (0%) |  |
| provenance | STRUCT(provenance VARCHAR, trust VARCHAR) | 0 (0%) |  |
| validated | BOOLEAN | 0 (0%) |  |
| cordis_ec_contribution | DOUBLE | 0 (0%) |  |
| cordis_type | VARCHAR | 0 (0%) |  |

## **relation_topic** - 0 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| type | VARCHAR | 0 (0%) |  |
| source_id | UBIGINT | 0 (0%) |  |
| topic_id | INTEGER | 0 (0%) |  |
| score | FLOAT | 0 (0%) |  |
| created_at | TIMESTAMP | 0 (0%) |  |

## **work** - 0 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| id | UBIGINT | 0 (0%) |  |
| openaireId | VARCHAR | 0 (0%) |  |
| title | VARCHAR | 0 (0%) |  |
| publicationDate | DATE | 0 (0%) |  |
| publisher | VARCHAR | 0 (0%) |  |
| openAccessColor | VARCHAR | 0 (0%) |  |
| isGreen | BOOLEAN | 0 (0%) |  |
| isInDiamondJournal | BOOLEAN | 0 (0%) |  |
| publiclyFunded | BOOLEAN | 0 (0%) |  |
| language | STRUCT(code VARCHAR, "label" VARCHAR) | 0 (0%) |  |
| bestAccessRight | STRUCT(code VARCHAR, "label" VARCHAR, scheme VARCHAR) | 0 (0%) |  |
| authors | STRUCT(fullName VARCHAR, "name" VARCHAR, pid STRUCT(id STRUCT(scheme VARCHAR, "value" VARCHAR), provenance STRUCT(provenance VARCHAR, trust VARCHAR)), rank BIGINT, surname VARCHAR)[] | 0 (0%) |  |
| subjects | STRUCT(provenance STRUCT(provenance VARCHAR, trust VARCHAR), subject STRUCT(scheme VARCHAR, "value" VARCHAR))[] | 0 (0%) |  |
| descriptions | VARCHAR[] | 0 (0%) |  |
| pids | STRUCT(scheme VARCHAR, "value" VARCHAR)[] | 0 (0%) |  |
| sources | VARCHAR[] | 0 (0%) |  |
| formats | VARCHAR[] | 0 (0%) |  |
| instances | STRUCT(accessRight STRUCT(code VARCHAR, "label" VARCHAR, openAccessRoute VARCHAR, scheme VARCHAR), alternateIdentifiers STRUCT(scheme VARCHAR, "value" VARCHAR)[], articleProcessingCharge JSON, license VARCHAR, pids STRUCT(scheme VARCHAR, "value" VARCHAR)[], publicationDate DATE, refereed VARCHAR, "type" VARCHAR, urls VARCHAR[])[] | 0 (0%) |  |
| citationCount | DOUBLE | 0 (0%) |  |
| influence | DOUBLE | 0 (0%) |  |
| views | BIGINT | 0 (0%) |  |
| countries | VARCHAR[] | 0 (0%) |  |
| container | STRUCT(edition JSON, ep VARCHAR, iss VARCHAR, issnLinking JSON, issnOnline VARCHAR, issnPrinted VARCHAR, "name" VARCHAR, sp VARCHAR, vol VARCHAR) | 0 (0%) |  |
| link_tier | SMALLINT | 0 (0%) |  |
| is_translated | BOOLEAN | 0 (0%) |  |
| is_ch | BOOLEAN | 0 (0%) |  |
| pred | FLOAT | 0 (0%) |  |
| minority_qid | VARCHAR[] | 0 (0%) |  |
| pillars | UTINYINT | 0 (0%) |  |
| theme | VARCHAR | 0 (0%) |  |

