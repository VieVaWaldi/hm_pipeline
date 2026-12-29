"""
Tests for the merge of duplicate organizations, on small in-memory tables.

    ENV=dev uv run pytest tests/pipelines/core_v4/test_organization_dedup.py
"""

import random

import duckdb
import pytest

from pipelines.core_v4.transformation_steps.organization_dedup import merge_duplicate_organizations

DEFAULTS = {
    "legalName": None, "legalShortName": None, "websiteUrl": None, "alternativeNames": None, "countryCode": None,
    "rorId": None, "wikiId": None, "pids": [],
}


def merge(organizations, relations=(), ror_names=None):
    """organizations: {id: {column: value}}; relations: (source, sourceType, target, targetType, name[, validated[, provenance]]).
    ror_names: {rorId: names}, by default ROR knows every rorId under all the names it has in `organizations`.
    Returns (stats, {id: merged record}, connection)."""
    con = duckdb.connect()
    if ror_names is None:
        ror_names = {}
        for values in organizations.values():
            if values["rorId"]:
                ror_names.setdefault(values["rorId"], []).append(values["legalName"])
    con.execute("ATTACH ':memory:' AS ror")
    con.execute('CREATE TABLE ror.organizations (id VARCHAR, names STRUCT("value" VARCHAR, "types" VARCHAR[], lang VARCHAR)[])')
    for ror_id, names in ror_names.items():
        con.execute("INSERT INTO ror.organizations VALUES (?, ?)", [ror_id, [{"value": n, "types": [], "lang": None} for n in names]])
    con.execute(
        "CREATE TABLE organization (id UBIGINT, legalName VARCHAR, legalShortName VARCHAR, websiteUrl VARCHAR,"
        " alternativeNames VARCHAR[], countryCode VARCHAR, rorId VARCHAR, wikiId VARCHAR,"
        " pids STRUCT(scheme VARCHAR, value VARCHAR)[])"
    )
    con.execute(
        "CREATE TABLE relation (source UBIGINT, sourceType VARCHAR, target UBIGINT, targetType VARCHAR,"
        ' relType STRUCT("name" VARCHAR, "type" VARCHAR), provenance STRUCT(provenance VARCHAR, trust VARCHAR), validated BOOLEAN)'
    )
    for id_, values in organizations.items():
        con.execute("INSERT INTO organization VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", [id_, *{**DEFAULTS, **values}.values()])
    for source, source_type, target, target_type, name, *rest in relations:
        validated, provenance = (*rest, *(False, "p")[len(rest):])
        con.execute(
            "INSERT INTO relation VALUES (?, ?, ?, ?, ?, ?, ?)",
            [source, source_type, target, target_type, {"name": name, "type": "x"}, {"provenance": provenance, "trust": "1"}, validated],
        )
    stats = merge_duplicate_organizations(con)
    cursor = con.execute("SELECT * FROM organization ORDER BY id")
    columns = [c[0] for c in cursor.description]
    return stats, {row[0]: dict(zip(columns, row)) for row in cursor.fetchall()}, con


def groups(merged):
    return {id_: record["mergedIds"] for id_, record in merged.items()}


def org(name=None, country=None, ror=None, **other):
    return {"legalName": name, "countryCode": country, "rorId": ror, **other}


def participates(project, organization, *rest):
    return (project, "project", organization, "organization", "hasParticipant", *rest)


def authored(work, organization, *rest):
    return (work, "product", organization, "organization", "hasAuthorInstitution", *rest)


# ---------------------------------------------------------------------------
# Rules
# ---------------------------------------------------------------------------
def test_same_ror_is_the_same_organization_whatever_the_name():
    stats, merged, _ = merge({1: org("A", "DE", "r1"), 2: org("B", "AT", "r1"), 3: org("A", "DE", "r2")})
    assert groups(merged) == {1: [2], 3: []}
    assert (stats["same_ror"], stats["name_and_country"], stats["name_without_country"]) == (1, 0, 0)


def test_same_name_key_and_country():
    stats, merged, _ = merge(
        {1: org("Universität  Köln", "DE"), 2: org("UNIVERSITAT-KOLN.", "DE"), 3: org("Universität Köln", "AT"), 4: org("Köln", "DE")}
    )
    assert groups(merged) == {1: [2], 3: [], 4: []}
    assert stats["name_and_country"] == 1


def test_name_and_country_join_the_only_ror_of_the_name():
    _, merged, _ = merge({1: org("A", "DE"), 2: org("A", "DE", "r1"), 3: org("A", "DE")})
    assert groups(merged) == {2: [1, 3]}


def test_different_rors_block_name_and_country_for_the_whole_name():
    stats, merged, _ = merge({1: org("A", "DE", "r1"), 2: org("A", "DE", "r2"), 3: org("A", "DE"), 4: org("A", "DE"), 5: org("A")})
    assert groups(merged) == {1: [], 2: [], 3: [], 4: [], 5: []}
    assert stats["relations_collapsed"] == 0


def test_record_without_country_joins_the_only_country_of_its_name():
    stats, merged, _ = merge({1: org("A", "DE"), 2: org("A"), 3: org("A"), 4: org("A", "DE")})
    assert groups(merged) == {1: [2, 3, 4]}
    assert (stats["name_and_country"], stats["name_without_country"]) == (1, 2)


def test_record_without_country_stays_alone_when_the_name_exists_in_several_countries():
    _, merged, _ = merge({1: org("A", "DE"), 2: org("A", "AT"), 3: org("A"), 4: org("A", "DE")})
    assert groups(merged) == {1: [4], 2: [], 3: []}


def test_record_without_country_can_be_the_one_with_the_ror():
    stats, merged, _ = merge({1: org("A", "DE"), 2: org("A", None, "r1")})
    assert groups(merged) == {2: [1]}
    assert merged[2]["countryCode"] == "DE"
    assert stats["name_without_country"] == 1


def test_name_without_any_country_is_merged_for_all_its_records_when_two_share_a_project():
    records = {1: org("TPP"), 2: org("TPP"), 3: org("TPP"), 4: org("Other"), 5: org("Other")}
    stats, merged, _ = merge(records, [participates(10, 1), participates(10, 2), participates(10, 4), participates(11, 5)])
    assert groups(merged) == {1: [2, 3], 4: [], 5: []}
    assert (stats["shared_project"], stats["name_only"], stats["relations_collapsed"]) == (2, 0, 1)


def test_sharing_a_work_is_not_sharing_a_project():
    _, merged, _ = merge({1: org("TPP"), 2: org("TPP")}, [authored(10, 1), authored(10, 2)])
    assert groups(merged) == {1: [], 2: []}


def test_name_without_any_country_and_shared_project_needs_two_words():
    stats, merged, _ = merge({1: org("Verein Alte Mühle"), 2: org("verein alte muhle"), 3: org("TPP"), 4: org("TPP")})
    assert groups(merged) == {1: [2], 3: [], 4: []}
    assert (stats["shared_project"], stats["name_only"]) == (0, 1)


def test_abbreviation_with_dots_is_not_several_words():
    _, merged, _ = merge({1: org("T.P.P."), 2: org("T.P.P."), 3: org("A.B. Verein"), 4: org("AB Verein"), 5: org("A.B. Verein")})
    assert groups(merged) == {1: [], 2: [], 3: [5], 4: []}


def test_generic_names_that_also_exist_with_countries_stay_separate():
    records = {i: org("Ministry of Health") for i in (1, 2, 3)}
    records |= {4: org("Ministry of Health", "DE"), 5: org("Ministry of Health", "AT")}
    _, merged, _ = merge(records, [participates(10, 1), participates(10, 4)])  # a record with a country is no evidence
    assert groups(merged) == {i: [] for i in range(1, 6)}


def test_shared_project_merges_records_without_a_country_only_with_each_other():
    records = {1: org("Yale", "US", "r1"), 2: org("Yale", "GB"), 3: org("Yale"), 4: org("Yale"), 5: org("Yale"), 6: org("Yale", None, "r1")}
    stats, merged, _ = merge(records, [participates(10, 3), participates(10, 4)])
    assert groups(merged) == {1: [6], 2: [], 3: [4, 5]}
    assert merged[3]["countryCode"] is None and merged[3]["rorId"] is None
    assert stats["shared_project"] == 2


def test_shared_project_merges_although_the_name_carries_several_rors():
    records = {1: org("A", "DE", "r1"), 2: org("A", "DE", "r2"), 3: org("A"), 4: org("A")}
    _, merged, _ = merge(records, [participates(10, 3), participates(10, 4)])
    assert groups(merged) == {1: [], 2: [], 3: [4]}


def test_shared_project_does_not_replace_the_only_country_of_a_name():
    stats, merged, _ = merge({1: org("A", "DE"), 2: org("A"), 3: org("A")}, [participates(10, 2), participates(10, 3)])
    assert groups(merged) == {1: [2, 3]}
    assert (stats["name_without_country"], stats["shared_project"]) == (2, 0)


# ---------------------------------------------------------------------------
# rorIds that ROR does not list under the name of the record
# ---------------------------------------------------------------------------
def test_wrong_ror_does_not_merge_two_organizations():
    records = {1: org("Lane College", "US", "r1"), 2: org("Landmark College", "US", "r1"), 3: org("LANE-COLLEGE", "US", "r1")}
    stats, merged, _ = merge(records, ror_names={"r1": ["Lane College"]})
    assert groups(merged) == {1: [3], 2: []}
    assert merged[2]["rorId"] == "r1"
    assert stats["same_ror"] == 1


def test_records_with_the_same_unconfirmed_ror_and_name_are_merged():
    records = {1: org("A", "DE", "r1"), 2: org("a", "AT", "r1"), 3: org(None, "DE", "r1"), 4: org(None, "DE", "r1")}
    stats, merged, _ = merge(records, ror_names={})
    assert groups(merged) == {1: [2], 3: [], 4: []}
    assert stats["same_ror"] == 1


def test_records_without_a_ror_do_not_join_an_unconfirmed_one():
    records = {1: org("Alte Mühle", "DE", "r1"), 2: org("Alte Mühle", "DE"), 3: org("Alte Mühle", "DE"), 4: org("Alte Mühle"), 5: org("Lane")}
    _, merged, _ = merge(records, ror_names={"r1": ["Lane"]})
    assert groups(merged) == {1: [], 2: [3, 4], 5: []}
    assert merged[2]["rorId"] is None


def ror_pids(*ids):
    return [{"scheme": "ROR", "value": id_} for id_ in ids]


def test_wrong_first_ror_is_replaced_by_the_one_in_the_pids_that_has_the_name():
    records = {1: org("Uni Penn", "US", "press", pids=ror_pids("press", "penn")), 2: org("Uni Penn"), 3: org("Uni Penn", "US")}
    _, merged, _ = merge(records, ror_names={"press": ["Uni Penn Press"], "penn": ["Penn", "UNI PENN"]})
    assert groups(merged) == {1: [2, 3]}
    assert merged[1]["rorId"] == "penn"
    assert merged[1]["pids"] == ror_pids("penn", "press")


@pytest.mark.parametrize(
    "ror_names, expected",
    [
        ({"r1": ["Other"], "r2": ["Another"]}, "r1"),  # no id has the name
        ({"r1": ["Other"], "r2": ["Uni"], "r3": ["Uni"]}, "r1"),  # two others have it
        ({"r1": ["Uni"], "r2": ["Uni"]}, "r1"),  # the current one has it already
    ],
)
def test_ror_is_only_replaced_when_exactly_one_other_has_the_name(ror_names, expected):
    _, merged, _ = merge({1: org("Uni", "US", "r1", pids=ror_pids("r1", "r2", "r3"))}, ror_names=ror_names)
    assert merged[1]["rorId"] == expected


def test_a_wrong_ror_without_an_alternative_stays_unconfirmed():
    records = {1: org("Uni", "US", "r1", pids=ror_pids("r1")), 2: org("Uni"), 3: org("Other", "US", "r1")}
    _, merged, _ = merge(records, ror_names={"r1": ["Other"]})
    assert groups(merged) == {1: [], 2: [], 3: []}
    assert merged[1]["rorId"] == "r1"


def test_unconfirmed_ror_counts_as_a_different_ror_of_its_name():
    records = {1: org("A", "DE", "r1"), 2: org("A", "DE", "r2"), 3: org("A", "DE"), 4: org("A", "DE")}
    _, merged, _ = merge(records, ror_names={"r1": ["A"]})
    assert groups(merged) == {1: [], 2: [], 3: [], 4: []}


def test_names_without_any_country_join_their_only_ror_but_never_two():
    records = {1: org("Alte Mühle"), 2: org("Alte Mühle", None, "r1"), 3: org("Neue Mühle", None, "r2"), 4: org("Neue Mühle", None, "r3"), 5: org("Neue Mühle")}
    stats, merged, _ = merge(records, [participates(10, 3), participates(10, 5)])
    assert groups(merged) == {2: [1], 3: [], 4: [], 5: []}
    assert stats["name_only"] == 1


@pytest.mark.parametrize("name", [None, "", "--- ..."])
def test_empty_names_are_never_merged_by_name(name):
    _, merged, _ = merge({1: org(name, "DE"), 2: org(name, "DE"), 3: org(name), 4: org(name, "DE", "r1"), 5: org("X", "DE", "r1")})
    assert groups(merged) == {i: [] for i in range(1, 6)}  # 4 neither: without a name its rorId cannot be confirmed


def test_a_chain_of_names_never_joins_two_rors():
    # r1 is known as A and B, r2 as B and C: B is ambiguous, A and C are not
    records = {
        1: org("A", "DE", "r1"), 2: org("B", "DE", "r1"), 3: org("B", "DE", "r2"), 4: org("C", "DE", "r2"),
        5: org("A", "DE"), 6: org("B", "DE"), 7: org("C", "DE"), 8: org("C"),
    }
    _, merged, _ = merge(records)
    assert groups(merged) == {1: [2, 5], 3: [4, 7, 8], 6: []}


def test_a_chain_through_a_ror_joins_all_its_names():
    _, merged, _ = merge({1: org("A", "DE", "r1"), 2: org("B", "DE", "r1"), 3: org("A", "DE"), 4: org("B")})
    assert groups(merged) == {1: [2, 3, 4]}


def test_no_group_ever_holds_two_rors():
    rng = random.Random(1)
    records = {
        i: org(rng.choice(["A", "B", "C", "D", "E E", "F F", "G", "H"]), rng.choice([None, None, None, "DE", "AT"]), rng.choice([None, None, "r1", "r2", "r3", "r4"]))
        for i in range(1, 300)
    }
    for start in range(1, 300, 6):
        sample = {i: records[i] for i in range(start, min(start + 12, 300))}
        ror_names = {ror: rng.sample(["A", "B", "C", "D", "E E", "F F"], 3) for ror in ("r1", "r2", "r3")}
        _, merged, _ = merge(sample, [participates(rng.randint(100, 103), i) for i in sample], ror_names)
        for kept, others in groups(merged).items():
            assert len({sample[i]["rorId"] for i in [kept, *others]} - {None}) <= 1
        assert sorted(sum(groups(merged).values(), list(merged))) == sorted(sample)


# ---------------------------------------------------------------------------
# Kept record
# ---------------------------------------------------------------------------
def test_kept_record_is_the_one_with_a_ror_then_a_country_then_most_relations_then_the_smallest_id():
    busy = [authored(work, 3) for work in range(100, 105)]
    _, merged, _ = merge({3: org("A", "DE"), 4: org("A", "DE", "r1")}, busy)
    assert list(merged) == [4]
    _, merged, _ = merge({3: org("A"), 4: org("A", "DE")}, busy)
    assert list(merged) == [4]
    _, merged, _ = merge({2: org("A", "DE"), 3: org("A", "DE"), 4: org("A", "DE")}, busy)
    assert list(merged) == [3]
    _, merged, _ = merge({3: org("A", "DE"), 2: org("A", "DE")})
    assert list(merged) == [2]


def test_gaps_are_filled_and_names_and_pids_united():
    pic = lambda value: {"scheme": "PIC", "value": value}
    _, merged, _ = merge(
        {
            1: org("Uni A", None, "r1", websiteUrl="kept.org", alternativeNames=["Alt"], pids=[pic("1"), pic("2")]),
            2: org("UNI A", "DE", legalShortName="UA", websiteUrl="other.org", alternativeNames=["Alt", "Uni A"], pids=[pic("2"), pic("3")]),
            3: org("Uni-A", "DE", wikiId="Q1", alternativeNames=None, pids=None),
        }
    )
    assert merged[1] == {
        "id": 1, "legalName": "Uni A", "legalShortName": "UA", "websiteUrl": "kept.org", "countryCode": "DE", "rorId": "r1",
        "wikiId": "Q1", "alternativeNames": ["Alt", "UNI A", "Uni-A"], "pids": [pic("1"), pic("2"), pic("3")], "mergedIds": [2, 3],
    }


def test_organizations_without_a_duplicate_are_unchanged():
    record = org("A", "DE", "r1", alternativeNames=["z", "a", "a"], pids=None)
    _, merged, _ = merge({1: record, 2: org("B", "DE"), 3: org("B", "DE")})
    assert merged[1] == {**DEFAULTS, **record, "id": 1, "mergedIds": []}


# ---------------------------------------------------------------------------
# Relations
# ---------------------------------------------------------------------------
def test_relations_are_repointed_and_duplicates_collapsed():
    relations = [
        participates(10, 1),
        participates(10, 2),  # same project as above after the merge
        participates(11, 2),
        authored(20, 1),
        authored(20, 2),
        authored(20, 3),  # another organization
        authored(10, 2),  # a work whose id equals a project id
        (10, "project", 2, "product", "produces"),  # a work whose id equals a merged organization id
    ]
    stats, _, con = merge({1: org("A", "DE"), 2: org("A", "DE", "r1"), 3: org("B", "DE")}, relations)
    rows = con.execute("SELECT source, sourceType, target, targetType, relType.name FROM relation ORDER BY ALL").fetchall()
    expected = {participates(10, 2), participates(11, 2), authored(20, 2), authored(20, 3), authored(10, 2), relations[-1]}
    assert rows == sorted(expected)
    assert stats["relations_collapsed"] == 2


def test_validated_row_wins_and_keeps_its_own_provenance():
    relations = [participates(10, 1, None, "a"), participates(10, 2, False, "b"), participates(10, 3, True, "c")]
    _, _, con = merge({i: org("A", "DE") for i in (1, 2, 3)}, relations)
    assert con.execute("SELECT target, validated, provenance.provenance FROM relation").fetchall() == [(1, True, "c")]


def test_relations_of_unmerged_organizations_are_left_alone():
    relations = [participates(10, 3), participates(10, 3), authored(20, 1)]  # the source itself lists 3 twice
    stats, _, con = merge({1: org("A", "DE"), 2: org("A", "DE"), 3: org("B", "DE")}, relations)
    assert con.execute("SELECT count(*) FROM relation").fetchone()[0] == 3
    assert stats["relations_collapsed"] == 0


def test_same_result_whatever_the_order_of_the_input():
    records = {1: org("A", "DE"), 2: org("A", "DE", "r1"), 3: org("a"), 4: org("B", "DE", "r1"), 5: org("B", "DE")}
    relations = [participates(10, i, None, f"p{i}") for i in records] + [authored(20, i) for i in records]
    _, merged, con = merge(records, relations)
    _, merged_again, con_again = merge(dict(reversed(records.items())), relations[::-1])
    assert merged == merged_again
    query = "SELECT * FROM relation ORDER BY ALL"
    assert con.execute(query).fetchall() == con_again.execute(query).fetchall()
