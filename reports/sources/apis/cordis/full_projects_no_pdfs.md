# full_projects_no_pdfs - Last updated: 15-12-2026

- **Path:** `data/duckdb/sources/cordis_full_projects_no_pdfs_raw.duckdb`
- **Size:** 169.5 MB
- **Tables:** 17

## TL;DR

| Table | Rows | Columns |
|---|---|---|
| fundingprogramme | 946 | 9 |
| institution | 18,423 | 19 |
| j_institution_person | 0 | 2 |
| j_project_fundingprogramme | 17,041 | 2 |
| j_project_institution | 43,412 | 9 |
| j_project_researchoutput | 72,210 | 2 |
| j_project_topic | 54,088 | 2 |
| j_project_weblink | 1,625 | 2 |
| j_researchoutput_institution | 204 | 2 |
| j_researchoutput_person | 143,743 | 3 |
| j_researchoutput_topic | 0 | 2 |
| j_researchoutput_weblink | 937 | 2 |
| person | 172,350 | 8 |
| project | 9,267 | 17 |
| researchoutput | 72,210 | 20 |
| topic | 922 | 5 |
| weblink | 24,925 | 5 |

## **fundingprogramme** - 946 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| id | INTEGER | 946 (100%) | 1 |
| code | VARCHAR | 946 (100%) | FP5-HUMAN POTENTIAL |
| title | VARCHAR | 946 (100%) | Programme for research, technological development and demonstration on "Improving the human research potential and the socio-economic knowledge base" (1998-2002) |
| short_title | VARCHAR | 69 (7%) | Improving the human research potential and the socio-economic knowledge base |
| framework_programme | VARCHAR | 946 (100%) | FP5 |
| pga | VARCHAR | 162 (17%) | FP5-HUMAN POTENTIAL |
| rcn | VARCHAR | 946 (100%) | 646 |
| created_at | TIMESTAMP | 946 (100%) | 2026-12-11 17:04:32.094406 |
| updated_at | TIMESTAMP | 946 (100%) | 2026-12-11 17:04:32.094408 |

## **institution** - 18,423 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| id | INTEGER | 18,423 (100%) | 1 |
| legal_name | VARCHAR | 18,423 (100%) | N/A |
| sme | BOOLEAN | 8,055 (44%) | True |
| url | VARCHAR | 3,854 (21%) | http://www.clondiag.com/ |
| short_name | VARCHAR | 5,516 (30%) | ULEEDS |
| vat_number | VARCHAR | 6,680 (36%) | ESG62612577 |
| street | VARCHAR | 18,032 (98%) | 49,Herestraat 49 |
| postbox | VARCHAR | 1,050 (6%) | 000 |
| postalcode | VARCHAR | 17,484 (95%) | 3000 |
| city | VARCHAR | 18,277 (99%) | LOUVAIN / LEUVEN |
| country | VARCHAR | 18,413 (100%) | BE |
| geolocation | JSON | 18,423 (100%) | null |
| type_title | VARCHAR | 8,118 (44%) | Higher or Secondary Education Establishments |
| nuts_level_0 | VARCHAR | 7,596 (41%) | DE |
| nuts_level_1 | VARCHAR | 6,669 (36%) | DE3 |
| nuts_level_2 | VARCHAR | 6,669 (36%) | DE30 |
| nuts_level_3 | VARCHAR | 7,123 (39%) | DE300 |
| created_at | TIMESTAMP | 18,423 (100%) | 2026-12-11 17:04:32.095057 |
| updated_at | TIMESTAMP | 18,423 (100%) | 2026-12-11 17:04:32.095059 |

## **j_institution_person** - 0 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| institution_id | INTEGER | 0 (0%) |  |
| person_id | INTEGER | 0 (0%) |  |

## **j_project_fundingprogramme** - 17,041 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| project_id | INTEGER | 17,041 (100%) | 1 |
| fundingprogramme_id | INTEGER | 17,041 (100%) | 1 |

## **j_project_institution** - 43,412 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| project_id | INTEGER | 43,412 (100%) | 1 |
| institution_id | INTEGER | 43,412 (100%) | 1 |
| institution_position | INTEGER | 43,412 (100%) | 1 |
| ec_contribution | FLOAT | 18,939 (44%) | 0.0 |
| net_ec_contribution | FLOAT | 19,114 (44%) | 126000.0 |
| total_cost | FLOAT | 19,106 (44%) | 126000.0 |
| type | VARCHAR | 43,412 (100%) | coordinator |
| organization_id | VARCHAR | 19,121 (44%) | 999979500 |
| rcn | INTEGER | 43,412 (100%) | 1111626 |

## **j_project_researchoutput** - 72,210 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| project_id | INTEGER | 72,210 (100%) | 2 |
| researchoutput_id | INTEGER | 72,210 (100%) | 1 |

## **j_project_topic** - 54,088 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| project_id | INTEGER | 54,088 (100%) | 1 |
| topic_id | INTEGER | 54,088 (100%) | 1 |

## **j_project_weblink** - 1,625 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| project_id | INTEGER | 1,625 (100%) | 8 |
| weblink_id | INTEGER | 1,625 (100%) | 1 |

## **j_researchoutput_institution** - 204 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| researchoutput_id | INTEGER | 204 (100%) | 72 |
| institution_id | INTEGER | 204 (100%) | 344 |

## **j_researchoutput_person** - 143,743 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| researchoutput_id | INTEGER | 143,743 (100%) | 1445 |
| person_id | INTEGER | 143,743 (100%) | 3 |
| person_position | INTEGER | 143,743 (100%) | 1 |

## **j_researchoutput_topic** - 0 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| researchoutput_id | INTEGER | 0 (0%) |  |
| topic_id | INTEGER | 0 (0%) |  |

## **j_researchoutput_weblink** - 937 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| researchoutput_id | INTEGER | 937 (100%) | 20225 |
| weblink_id | INTEGER | 937 (100%) | 2302 |

## **person** - 172,350 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| id | INTEGER | 172,350 (100%) | 1 |
| title | VARCHAR | 0 (0%) |  |
| name | VARCHAR | 172,350 (100%) | BRUNETTI B G (LabS TECH Network coordinator |
| first_name | VARCHAR | 0 (0%) |  |
| last_name | VARCHAR | 0 (0%) |  |
| telephone_number | VARCHAR | 0 (0%) |  |
| created_at | TIMESTAMP | 172,350 (100%) | 2026-12-11 17:04:34.705222 |
| updated_at | TIMESTAMP | 172,350 (100%) | 2026-12-11 17:04:34.705224 |

## **project** - 9,267 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| id | INTEGER | 9,267 (100%) | 1 |
| id_original | VARCHAR | 9,267 (100%) | HPMI-CT-2001-00146 |
| doi | VARCHAR | 2,325 (25%) | 10.3030/892618 |
| title | VARCHAR | 9,267 (100%) | Polymers for photonics and electronics |
| acronym | VARCHAR | 5,688 (61%) | CF-PRONET |
| status | VARCHAR | 2,328 (25%) | CLOSED |
| start_date | DATE | 9,267 (100%) | 2001-09-01 |
| end_date | DATE | 8,792 (95%) | 2005-08-31 |
| ec_signature_date | DATE | 2,325 (25%) | 2020-04-23 |
| total_cost | FLOAT | 8,535 (92%) | 444000.0 |
| ec_max_contribution | FLOAT | 8,659 (93%) | 444000.0 |
| objective | VARCHAR | 6,936 (75%) | Mutations in the Cystic Fibrosis Transmembrane Conductance Regulator (CFTR) affect the maturation and trafficking of the protein in the cell or cause dysfunction of this cell surface expressed chlorid… |
| call_identifier | VARCHAR | 2,416 (26%) | IHP-MCIF-99-1 |
| call_title | VARCHAR | 1,890 (20%) | IHP-MCIF-99-1 |
| call_rcn | VARCHAR | 2,416 (26%) | 91324 |
| created_at | TIMESTAMP | 9,267 (100%) | 2026-12-11 17:04:32.089905 |
| updated_at | TIMESTAMP | 9,267 (100%) | 2026-12-11 17:04:32.089912 |

## **researchoutput** - 72,210 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| id | INTEGER | 72,210 (100%) | 1 |
| id_original | VARCHAR | 72,210 (100%) | QLG1-CT-2001-01005_36232_DELIV |
| from_pdf | BOOLEAN | 72,210 (100%) | False |
| type | VARCHAR | 72,210 (100%) | relatedResult |
| doi | VARCHAR | 36,316 (50%) | 10.3390/aerospace9020067 |
| title | VARCHAR | 72,210 (100%) | Generation of inbred F508 del CFTR mutant mice in 4 different genetic backgrounds |
| publication_date | DATE | 71,468 (99%) | 2005-04-12 |
| journal | VARCHAR | 39,687 (55%) | EUR 20483 EN (2003), pp 32. Free of charge |
| summary | VARCHAR | 23,560 (33%) | This brochure presents the activities of LabS TECH (Laboratories on Science and Technology for the conservation of the European Cultural Heritage), a network of prestigious conservation institutions, … |
| comment | VARCHAR | 6,007 (8%) | A mouse breeding programme was started to obtain congenic F508del-CFTR mice in different genetic backgrounds (FVB; C57BL/6; 129/Sv; BALB/C). Attempts to include DBA as the fifth background were stoppe… |
| fulltext | VARCHAR | 0 (0%) |  |
| funding_number | VARCHAR | 0 (0%) |  |
| journal_number | VARCHAR | 24,779 (34%) | Vol. 15(2) 2020 |
| journal_title | VARCHAR | 39,687 (55%) | EUR 20483 EN (2003), pp 32. Free of charge |
| published_pages | VARCHAR | 17,625 (24%) | 32 |
| published_year | VARCHAR | 43,823 (61%) | 2003 |
| publisher | VARCHAR | 43,800 (61%) | Croatian Academy of Engineering |
| issn | VARCHAR | 28,820 (40%) | 1331-7210 |
| created_at | TIMESTAMP | 72,210 (100%) | 2026-12-11 17:04:32.137383 |
| updated_at | TIMESTAMP | 72,210 (100%) | 2026-12-11 17:04:32.137385 |

## **topic** - 922 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| id | INTEGER | 922 (100%) | 1 |
| name | VARCHAR | 922 (100%) | natural sciences |
| level | INTEGER | 922 (100%) | 0 |
| created_at | TIMESTAMP | 922 (100%) | 2026-12-11 17:04:32.091242 |
| updated_at | TIMESTAMP | 922 (100%) | 2026-12-11 17:04:32.091245 |

## **weblink** - 24,925 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| id | INTEGER | 24,925 (100%) | 1 |
| url | VARCHAR | 24,925 (100%) | https://web.archive.org/web/20010805203945/http://www.esf.org/euresco/01/pc01138a.htm |
| title | VARCHAR | 433 (2%) | Project website |
| created_at | TIMESTAMP | 24,925 (100%) | 2026-12-11 17:04:32.293246 |
| updated_at | TIMESTAMP | 24,925 (100%) | 2026-12-11 17:04:32.293248 |

