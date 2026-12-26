rule load_oa_topics:
    # No download rule: the CSV is placed by hand.
    input:
        DUMP_PATHS["oa_topics"]["path_raw"],
    output:
        DUMP_PATHS["oa_topics"]["path_duck"],
    log:
        str(LOGGING_PATH / "load_oa_topics.log"),
    shell:
        "python -m sources.dumps.oa_topics.loader &> {log}"
