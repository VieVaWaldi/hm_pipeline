# staging_limit - Last updated: 15-12-2026

- **Path:** `data/duckdb/core/core_v4_limit_staging.duckdb`
- **Size:** 0.8 MB
- **Tables:** 4

## TL;DR

| Table | Rows | Columns |
|---|---|---|
| organization | 500 | 22 |
| project | 500 | 18 |
| relation | 0 | 9 |
| work | 0 | 24 |

## **organization** - 500 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| id | UBIGINT | 500 (100%) | 11759239505163002302 |
| openaireId | VARCHAR | 500 (100%) | mk0_________::3a0574383de69b97813edc1c5d1be45f |
| legalName | VARCHAR | 500 (100%) | Masarykova univerzita / Rektorát |
| legalShortName | VARCHAR | 478 (96%) | Universität Innsbruck - Institut für Mechatronik |
| websiteUrl | VARCHAR | 196 (39%) | http://www2.mrc-lmb.cam.ac.uk |
| alternativeNames | VARCHAR[] | 193 (39%) | ["LMB"] |
| countryCode | VARCHAR | 345 (69%) | GB |
| rorId | VARCHAR | 126 (25%) | https://ror.org/03vcm6439 |
| wikiId | VARCHAR | 65 (13%) | Q3214408 |
| pids | STRUCT(scheme VARCHAR, "value" VARCHAR)[] | 216 (43%) | [{"scheme": "OrgReg", "value": "UK1013"}] |
| rorStatus | VARCHAR | 126 (25%) | active |
| rorEstablished | INTEGER | 109 (22%) | 1968 |
| rorTypes | VARCHAR[] | 126 (25%) | ["facility"] |
| rorLocations | JSON | 126 (25%) | [{"geonames_id":2972315,"geonames_details":{"continent_code":"EU","continent_name":"Europe","country_code":"FR","country_name":"France","country_subdivision_code":"OCC","country_subdivision_name":"Occ… |
| geolocation | DOUBLE[] | 170 (34%) | [43.60426, 1.44367] |
| geolocation_source | VARCHAR | 170 (34%) | ror |
| rorRelationships | JSON | 126 (25%) | [{"type":"parent","label":"Institut National des Sciences Appliquées de Toulouse","id":"https://ror.org/01h8pf755"},{"type":"parent","label":"Institut des Sciences de l'Information et de leurs Interac… |
| address_street | VARCHAR | 6 (1%) | LATOKARTANONKAARI 9 |
| address_postalcode | VARCHAR | 6 (1%) | 00790 |
| address_city | VARCHAR | 6 (1%) | Helsinki |
| address_country | VARCHAR | 6 (1%) | FI |
| nuts3 | VARCHAR | 6 (1%) | FI1B1 |

## **project** - 500 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| id | UBIGINT | 500 (100%) | 5074298163293383572 |
| openaireId | VARCHAR | 500 (100%) | 100010414___::2383ea6f558581c1a8dcd370ea931aae |
| grantId | VARCHAR | 500 (100%) | SS-2018-165 |
| title | VARCHAR | 500 (100%) | An investigation into the extent of dynamic hyperinflation in COPD patients attending a community based pulmonary rehabilitation programme. |
| acronym | VARCHAR | 0 (0%) |  |
| websiteUrl | VARCHAR | 0 (0%) |  |
| startDate | DATE | 500 (100%) | 2018-01-01 |
| endDate | DATE | 472 (94%) | 2016-08-31 |
| callIdentifier | VARCHAR | 472 (94%) | Postdoctoral Researcher TT |
| keywords | VARCHAR | 82 (16%) | Educational sciences |
| openAccessMandateForPublications | BOOLEAN | 500 (100%) | False |
| openAccessMandateForDataset | BOOLEAN | 500 (100%) | False |
| subjects | VARCHAR[] | 0 (0%) |  |
| fundings | STRUCT(fundingStream STRUCT(description VARCHAR, id VARCHAR), jurisdiction VARCHAR, "name" VARCHAR, shortName VARCHAR)[] | 500 (100%) | [{"fundingStream": {"description": "Summer Student Scholarships - Capacity Building and Leadership Enhancement", "id": "100010414::Summer Student Scholarships::Capacity Building and Leadership Enhance… |
| frameworkProgrammes | VARCHAR[] | 28 (6%) | ["Summer Student Scholarships"] |
| summary | VARCHAR | 61 (12%) | Information provides a solid and constructive foundation for dialogue among people, for the individuals choice-making and broadly for decision-making in society. A key challenge with regard to the rel… |
| doi | VARCHAR | 0 (0%) |  |
| granted | STRUCT(currency VARCHAR, fundedAmount DOUBLE, totalCost DOUBLE) | 500 (100%) | {"currency": "EUR", "fundedAmount": 2400.0, "totalCost": 0.0} |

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

