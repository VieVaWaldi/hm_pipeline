import pytest

from enrichment.minority_matching.matcher import (
    Group,
    MinorityMatcher,
    Rules,
    load_groups,
    load_rules,
    normalize,
)

GROUPS = [
    Group("Q7325", ["Jewish", "Jews", "Jew", "yiddish", "Jewish people"], "Jewish people"),
    Group("Q48199", ["sami", "Sámi", "Saami", "same", "joik", "Sámi people"], "Sámi people"),
    Group("Q1799968", ["ladin", "gardenese"], "Ladins"),
    Group("Q185461", ["Suraye", "Assyrians"], "Assyrians"),
    Group("Q377085", ["Suraye", "Arameans"], "Arameans"),
    Group("Q1", ["Kashubians", "Kaszëbi", "Silesians"], "Kashubians"),
    Group("Q2", ["Eli", "Watter"], "Eli"),
]
RULES = Rules(blocklist={"same", "watter", "eli"})


@pytest.fixture(scope="module")
def m():
    return MinorityMatcher(GROUPS, RULES)


def test_normalize():
    assert normalize("  Sámi   Ładin\tßeta ") == "sami ladin sseta"
    assert normalize("Vad’d’a") == "vad'd'a"
    assert normalize("Sámi", lower=False) == "Sami"


def test_accents_and_case_insensitive_for_long_keywords(m):
    assert m.qids("Music of the SÁMI people, from Sápmi") == ["Q48199"]  # 'sámi people' is long: any case
    assert m.qids("kaszebi and SILESIANS") == ["Q1"]
    assert m.qids("SAAMI culture") == ["Q48199"]


def test_whole_word_boundaries(m):
    assert m.qids("Jewishness and Jewelry") == []  # Jewish/Jew inside longer words
    assert m.qids("ladins, ladin.") == ["Q1799968"]
    assert m.qids("ladinsky") == []
    assert m.qids("Jewish-American history") == ["Q7325"]  # punctuation is a boundary
    assert m.qids("XJews") == []


def test_short_keywords_need_exact_capitalisation(m):
    assert m.qids("Sami music") == ["Q48199"]
    assert m.qids("Sámi music") == ["Q48199"]  # accent stripped, case kept
    assert m.qids("sami music") == []
    assert m.qids("SAMI music") == []
    assert m.qids("Jews and Jew") == ["Q7325"]
    assert m.qids("jews") == []
    assert m.qids("Joik is a song") == ["Q48199"]


def test_blocklist_never_matches(m):
    assert m.qids("Eli Watter watter WATTER") == []
    assert m.qids("Same as before, the same result") == []


def test_multi_qid_keyword_returns_all_groups(m):
    assert m.qids("The Suraye of Turabdin") == ["Q185461", "Q377085"]


def test_no_typo_tolerance():
    matcher = MinorityMatcher([Group("Q1", ["Manx people"]), Group("Q2", ["the jews"]), Group("Q3", ["gardenese"])])
    assert matcher.qids("Many people read the news in Gardenes") == []
    assert matcher.qids("Manx people, the Jews, Gardenese") == ["Q1", "Q2", "Q3"]


def test_match_position_and_keyword(m):
    text = "  Ladins and   Sámi music"
    found = {(hit.keyword, normalize(text, lower=False)[hit.start : hit.end]) for hit in m.find(text)}
    assert found == {("ladins", "Ladins"), ("sami", "Sami")}


def test_empty_and_non_text(m):
    assert m.qids("") == []
    assert m.find("") == []


def test_load_groups_overrides_and_titular():
    rows = [
        ("Q7325", ["Q7325", "Q999"], "Jewish people", ["Jewish"]),
        ("Q42884", ["Q42884"], "Germans", ["Germans"]),
        ("Q5", None, "Zed people", None),
    ]
    groups = load_groups(rows, term_overrides={"Q999": ["hebrew"]}, titular_majority={"Q42884"})
    assert [g.qid for g in groups] == ["Q7325", "Q5"]
    assert "hebrew" in groups[0].keywords  # override keyed by a merged qid is found
    assert MinorityMatcher(groups, Rules()).qids("Hebrew poems") == ["Q7325"]
    assert MinorityMatcher(groups, Rules()).qids("Zed people") == ["Q5"]  # the name itself is a keyword


JEWISH, SAMI, RUSSIANS, TURKS = "Q7325", "Q48199", "Q49542", "Q84072"
ALBANIANS, UZBEKS, CHAMS, YAKUTS = "Q179248", "Q483047", "Q383256", "Q486316"


@pytest.fixture(scope="module")
def real_rules():
    groups = [
        Group(JEWISH, ["Jewish", "Jews", "Hebrew"], "Jewish people"),
        Group(SAMI, ["sami", "same", "saami", "joik"], "Sámi people"),
        Group(RUSSIANS, ["Russian", "Russian people", "Rus"], "Russians"),
        Group(TURKS, ["Turkish", "Turkish people"], "Turks"),
        Group(ALBANIANS, ["Albanian"], "Albanians"),
        Group(UZBEKS, ["Uzbek"], "Uzbeks"),
        Group(CHAMS, ["Cham"], "Chams"),
        Group(YAKUTS, ["Sakha"], "Yakuts"),
    ]
    return MinorityMatcher(groups, load_rules())


@pytest.mark.parametrize(
    "text",
    [
        "the same", "Same", "Hebrew University", "Russian Federation", "Turkish economy", "Albanian law", "Uzbek cotton",
        "Cham in Switzerland", "Sakha Republic", "Kievan Rus",
    ],
)
def test_blocked_keywords_of_the_real_rules(real_rules, text):
    assert real_rules.qids(text) == []


@pytest.mark.parametrize(
    "text, qid",
    [
        ("Russians", RUSSIANS), ("Russian people", RUSSIANS), ("Turks", TURKS), ("Turkish people", TURKS),
        ("Sami", SAMI), ("Sámi people", SAMI), ("Saami", SAMI), ("a joik song", SAMI), ("Jewish", JEWISH), ("Jews", JEWISH),
        ("Albanians", ALBANIANS), ("Uzbeks", UZBEKS), ("Chams", CHAMS), ("Yakuts", YAKUTS),
    ],
)
def test_groups_with_a_blocked_keyword_still_match(real_rules, text, qid):
    assert real_rules.qids(text) == [qid]


def test_always_match_exempts_short_distinctive_keywords():
    g = [Group("Q48199", ["joik", "sami"])]
    strict = MinorityMatcher(g, Rules())
    relaxed = MinorityMatcher(g, Rules(always_match={"joik"}))
    assert strict.qids("a joik song") == []
    assert relaxed.qids("a joik song") == ["Q48199"]
    assert relaxed.qids("a sami song") == []  # not exempt
