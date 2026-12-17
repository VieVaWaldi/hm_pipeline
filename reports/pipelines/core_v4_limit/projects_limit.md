# projects_limit - Last updated: 15-12-2026

- **Path:** `data/duckdb/core/core_v4_limit_projects.duckdb`
- **Size:** 3.0 MB
- **Tables:** 5

## TL;DR

| Table | Rows | Columns |
|---|---|---|
| organization | 500 | 23 |
| project | 500 | 24 |
| relation | 0 | 9 |
| relation_topic | 500 | 5 |
| topic | 4,516 | 13 |

## **organization** - 500 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| id | UBIGINT | 500 (100%) | 9869253822156257748 |
| openaireId | VARCHAR | 500 (100%) | pending_org_::9f48db0b082998b358e91c92b06926ec |
| legalName | VARCHAR | 500 (100%) | Université de Reims Champagne Ardenne - CENTRE DE RECHERCHE EN STIC |
| legalShortName | VARCHAR | 478 (96%) | Université de Reims Champagne Ardenne - CENTRE DE RECHERCHE EN STIC |
| websiteUrl | VARCHAR | 196 (39%) | http://ipc.on.ca/ |
| alternativeNames | VARCHAR[] | 193 (39%) | ["Associa\u00e7\u00e3o Brasileira de Otorrinolaringologia e Cirurgia C\u00e9rvico-Facial"] |
| countryCode | VARCHAR | 345 (69%) | FR |
| rorId | VARCHAR | 126 (25%) | https://ror.org/03vcm6439 |
| wikiId | VARCHAR | 65 (13%) | Q3214408 |
| pids | STRUCT(scheme VARCHAR, "value" VARCHAR)[] | 216 (43%) | [{"scheme": "RNSR", "value": "RNSR:200415064L"}] |
| rorStatus | VARCHAR | 126 (25%) | active |
| rorEstablished | INTEGER | 109 (22%) | 1968 |
| rorTypes | VARCHAR[] | 126 (25%) | ["facility"] |
| rorLocations | JSON | 126 (25%) | [{"geonames_id":2972315,"geonames_details":{"continent_code":"EU","continent_name":"Europe","country_code":"FR","country_name":"France","country_subdivision_code":"OCC","country_subdivision_name":"Occ… |
| geolocation | DOUBLE[] | 170 (34%) | [43.60426, 1.44367] |
| geolocation_source | VARCHAR | 170 (34%) | ror |
| rorRelationships | JSON | 126 (25%) | [{"type":"parent","label":"Institut National des Sciences Appliquées de Toulouse","id":"https://ror.org/01h8pf755"},{"type":"parent","label":"Institut des Sciences de l'Information et de leurs Interac… |
| address_street | VARCHAR | 6 (1%) | 19 RUE DIDEROT |
| address_postalcode | VARCHAR | 6 (1%) | 92130 |
| address_city | VARCHAR | 6 (1%) | Issy Les Moulineaux |
| address_country | VARCHAR | 6 (1%) | FR |
| nuts3 | VARCHAR | 6 (1%) | FR105 |
| region | VARCHAR | 346 (69%) | Western Europe |

## **project** - 500 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| id | UBIGINT | 500 (100%) | 2470966327487102903 |
| openaireId | VARCHAR | 500 (100%) | aka_________::0debb0996b15425e12308be88149031e |
| grantId | VARCHAR | 500 (100%) | 79137 |
| title | VARCHAR | 500 (100%) | Russian scientist Lysakova invites me to go |
| acronym | VARCHAR | 0 (0%) |  |
| websiteUrl | VARCHAR | 0 (0%) |  |
| startDate | DATE | 500 (100%) | 2002-02-20 |
| endDate | DATE | 472 (94%) | 2002-12-31 |
| callIdentifier | VARCHAR | 472 (94%) | Ulkomaisten tutkijoiden työskentely Suomessa KY |
| keywords | VARCHAR | 82 (16%) | Statistics and probability |
| openAccessMandateForPublications | BOOLEAN | 500 (100%) | False |
| openAccessMandateForDataset | BOOLEAN | 500 (100%) | False |
| subjects | VARCHAR[] | 0 (0%) |  |
| fundings | STRUCT(fundingStream STRUCT(description VARCHAR, id VARCHAR), jurisdiction VARCHAR, "name" VARCHAR, shortName VARCHAR)[] | 500 (100%) | [{"fundingStream": null, "jurisdiction": "FI", "name": "Research Council of Finland", "shortName": "AKA"}] |
| frameworkProgrammes | VARCHAR[] | 28 (6%) | ["Investigator Led Projects"] |
| summary | VARCHAR | 61 (12%) | In the last 30 years, many new major textual sources of understanding and knowledge have become available for research, such as large corpuses of newspaper material, parliamentary material and fiction… |
| doi | VARCHAR | 0 (0%) |  |
| granted | STRUCT(currency VARCHAR, fundedAmount DOUBLE, totalCost DOUBLE) | 500 (100%) | {"currency": "EUR", "fundedAmount": 1510.0, "totalCost": 0.0} |
| is_translated | BOOLEAN | 500 (100%) | True |
| is_ch | BOOLEAN | 500 (100%) | False |
| pred | FLOAT | 500 (100%) | 0.1258673369884491 |
| minority_qid | VARCHAR[] | 9 (2%) | ["Q49542"] |
| pillars | UTINYINT | 500 (100%) | 0 |
| theme | VARCHAR | 9 (2%) | Economy |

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

## **relation_topic** - 500 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| type | VARCHAR | 500 (100%) | project |
| source_id | UBIGINT | 500 (100%) | 1200174225156821937 |
| topic_id | INTEGER | 500 (100%) | 12741 |
| score | FLOAT | 500 (100%) | 0.5430476665496826 |
| created_at | TIMESTAMP | 500 (100%) | 2026-12-15 14:55:32 |

## **topic** - 4,516 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| id | INTEGER | 4,516 (100%) | 10013 |
| subfield_id | VARCHAR | 4,516 (100%) | 1605 |
| field_id | VARCHAR | 4,516 (100%) | 16 |
| domain_id | VARCHAR | 4,516 (100%) | 3 |
| topic_name | VARCHAR | 4,516 (100%) | Asymmetric Synthesis and Catalysis |
| subfield_name | VARCHAR | 4,516 (100%) | Organic Chemistry |
| field_name | VARCHAR | 4,516 (100%) | Chemistry |
| domain_name | VARCHAR | 4,516 (100%) | Physical Sciences |
| keywords | VARCHAR | 4,516 (100%) | ["Organocatalysis","Enantioselective Reactions","Chiral Catalysts","Asymmetric Synthesis","C-C Bond Formation","Spirooxindoles","Hydrogen Bonding","Transition Metal Catalysis","Quaternary Stereocenter… |
| summary | VARCHAR | 4,516 (100%) | This cluster of papers covers recent advances in asymmetric catalysis, including organocatalysis, enantioselective reactions, chiral catalysts, asymmetric synthesis, C-C bond formation, spirooxindoles… |
| wikipedia_url | VARCHAR | 4,514 (100%) | https://en.wikipedia.org/wiki/Asymmetric_catalysis |
| created_at | TIMESTAMP | 4,516 (100%) | 2026-12-15 14:55:32 |
| updated_at | TIMESTAMP | 0 (0%) |  |

