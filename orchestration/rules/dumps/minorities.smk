rule discover_minorities_candidates:
    # Separate from loading because the live Wikidata query is slow and rate-limited.
    output:
        DUMP_PATHS["minorities"]["path_raw"],
    log:
        str(LOGGING_PATH / "discover_minorities_candidates.log"),
    shell:
        "python src/sources/dumps/minorities/extract.py &> {log}"


rule load_minorities:
    input:
        rules.discover_minorities_candidates.output,
    output:
        DUMP_PATHS["minorities"]["path_duck"],
    log:
        str(LOGGING_PATH / "load_minorities.log"),
    shell:
        "python src/sources/dumps/minorities/loader.py &> {log}"
