# minorities - Last updated: 15-12-2026

- **Path:** `data/duckdb/sources/minorities_raw.duckdb`
- **Size:** 0.5 MB
- **Tables:** 1

## TL;DR

| Table | Rows | Columns |
|---|---|---|
| minorities_raw | 312 | 16 |

## **minorities_raw** - 312 rows

| Column | Type | NotNull | Sample |
|---|---|---|---|
| qid | VARCHAR | 312 (100%) | Q7325 |
| merged_qids | VARCHAR[] | 312 (100%) | ["Q7325"] |
| group_name_en | VARCHAR | 312 (100%) | Jewish people |
| countries | VARCHAR[] | 312 (100%) | ["(global \u2014 see subgroups in dataset)"] |
| source_class | VARCHAR[] | 312 (100%) | ["manual_seed"] |
| population | DOUBLE | 80 (26%) | 14606000.0 |
| religions | VARCHAR[] | 82 (26%) | ["Judaism"] |
| native_languages | VARCHAR[] | 67 (21%) | ["Abaza"] |
| part_of | VARCHAR[] | 102 (33%) | ["Georgians"] |
| subclass_of | VARCHAR[] | 123 (39%) | ["Semitic people"] |
| diaspora | VARCHAR[] | 0 (0%) |  |
| ancestral_home | VARCHAR[] | 38 (12%) | ["Ladinia"] |
| admin_territory | VARCHAR[] | 22 (7%) | ["Kabardino-Balkaria", "Karachay-Cherkessia", "Moscow", "Stavropol Krai"] |
| has_parts | VARCHAR[] | 21 (7%) | ["Ashkenazi Jews", "Iranian", "Musta'arabi Jews", "Romaniote Jews", "Sephardi Jews", "Yemenite Jews"] |
| known_subgroups | STRUCT("name" VARCHAR, qid VARCHAR)[] | 13 (4%) | [{"name": "Ashkenazi Jews", "qid": "Q34069"}, {"name": "Sephardi Jews", "qid": "Q102251"}] |
| search_keywords | VARCHAR[] | 312 (100%) | ["Hebrajczyk", "Jew", "Jewish", "Jewish community", "Jewish nation", "Jewish people", "Jewish person", "Jewry", "Jews", "Jud", "Judinja", "The Jewish people", "The Jews", "evreic\u0103", "evreu", "heb… |

