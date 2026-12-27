import argparse

from pipelines.core_v4.enrichment.cli import add_common_args, resolve


def parse(*argv, **kw):
    parser = argparse.ArgumentParser()
    add_common_args(parser, **kw)
    return resolve(parser.parse_args(["--variant", "limit", *argv]))


def test_entity_default_and_values():
    assert parse().entities == ["project", "work"]
    assert parse("--entity", "both").entities == ["project", "work"]
    assert parse("--entity", "work").entities == ["work"]


def test_no_entity_flag_without_entities():
    parser = argparse.ArgumentParser()
    add_common_args(parser, entities=False, text=False)
    assert "--entity" not in parser.format_help()
