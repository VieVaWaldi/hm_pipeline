# The sources core_v4 reads: one Cordis query, ROR, OpenAIRE, minorities and the OpenAlex topics.
CORE_V4_EXCLUDE_SOURCES = ["arxiv", "coreac"]
CORE_V4_ONLY_QUERIES = {"cordis": ["full_projects_no_pdfs"]}


rule core_v4_raw_extraction:
    # Only downloads. The topics CSV is placed by hand.
    input:
        _api_extract_targets(exclude=CORE_V4_EXCLUDE_SOURCES, only_queries=CORE_V4_ONLY_QUERIES),
        rules.download_ror_dump.output,
        rules.download_openaire_dump.output,
        rules.discover_minorities_candidates.output,
        DUMP_PATHS["oa_topics"]["path_raw"],


# The two targets below ask for the data as well as the reports. The reports are in git,
# so on a fresh clone they exist although nothing has been built yet.
rule core_v4_raw_loading:
    # Loads every source into duckdb and writes its report.
    input:
        _api_load_targets(exclude=CORE_V4_EXCLUDE_SOURCES, only_queries=CORE_V4_ONLY_QUERIES),
        rules.load_ror_dump.output,
        rules.load_openaire_dump.output,
        rules.stage_openaire_dump.output,
        rules.load_minorities.output,
        rules.load_oa_topics.output,
        _api_report_targets(exclude=CORE_V4_EXCLUDE_SOURCES, only_queries=CORE_V4_ONLY_QUERIES),
        f"reports/sources/dumps/{REPORT_NAME_ROR_DUMP}.md",
        f"reports/sources/dumps/{REPORT_NAME_OPENAIRE_DUMP}.md",
        f"reports/sources/dumps/{REPORT_NAME_OPENAIRE_DUMP_STAGING}.md",
        f"reports/sources/dumps/{REPORT_NAME_MINORITIES}.md",
        f"reports/sources/dumps/{REPORT_NAME_OA_TOPICS}.md",


rule core_v4:
    # Transformation, enrichments and assemble, with their reports.
    input:
        CORE_V4_PATHS["staging"],
        CORE_V4_PATHS["projects"],
        CORE_V4_PATHS["works"],
        expand(
            f"reports/pipelines/{CORE_V4_PIPELINE}/{{name}}{CORE_V4_SUFFIX}.md",
            name=["staging", "projects", "works"],
        ),


rule core_v4_works_language:
    # Only the language tags of the works.
    input:
        _core_v4_success("language", "work"),


rule core_v4_works_dch:
    # Only the DCH classification of the works, with the steps it needs.
    input:
        _core_v4_success("dch", "work"),


rule core_v4_works_topics:
    # Only the topics of the works, with the steps they need. Theme is not included.
    input:
        _core_v4_success("topics", "work"),
