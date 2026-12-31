import argparse

from pipelines.core_v4.enrichment.cli import add_common_args, config_paths, resolve


def parse(*argv, **kw):
    parser = argparse.ArgumentParser()
    add_common_args(parser, **kw)
    return resolve(parser.parse_args(list(argv)))


def test_entity_default_and_values():
    assert parse().entities == ["project", "work"]
    assert parse("--entity", "both").entities == ["project", "work"]
    assert parse("--entity", "work").entities == ["work"]


def test_limit_switches_the_paths_and_test_caps_the_rows():
    full, sample = parse(), parse("--limit")
    for name in ("db", "enrichment_dir"):
        assert "core_v4_limit" in getattr(sample, name) and "core_v4_limit" not in getattr(full, name)
    assert sample.test_rows is None and parse("--test", "5").test_rows == 5
    assert config_paths(True).keys() == config_paths(False).keys()


def test_no_entity_flag_without_entities():
    parser = argparse.ArgumentParser()
    add_common_args(parser, entities=False, text=False)
    assert "--entity" not in parser.format_help()
