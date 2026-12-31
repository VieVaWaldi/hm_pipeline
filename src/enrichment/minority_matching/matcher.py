"""
Minority keyword matcher: Aho-Corasick over normalised text, no duckdb, no pipeline knowledge. Rules: README.md

    groups = load_groups_from_duckdb(path)          # minorities_raw rows -> Group
    matcher = MinorityMatcher(groups, load_rules())
    matcher.qids("Sámi joik and Romani music")      # ['Q48199', ...]
    matcher.find("...")                             # Match objects (keyword, qids, position)
"""

import re
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple

import ahocorasick
import yaml

MAX_AMBIGUOUS_LEN = 4
_EXTRA_TRANSLIT = str.maketrans({"ł": "l", "Ł": "L", "ø": "o", "Ø": "O", "đ": "d", "Đ": "D", "æ": "ae", "Æ": "AE"})
_APOSTROPHES = str.maketrans({"’": "'", "‘": "'", "`": "'", "´": "'", "ʼ": "'"})
_WS = re.compile(r"\s+")

RULES_PATH = Path(__file__).with_name("rules.yaml")


def strip_accents(text: str) -> str:
    text = text.translate(_EXTRA_TRANSLIT).replace("ß", "ss")
    return "".join(c for c in unicodedata.normalize("NFKD", text) if not unicodedata.combining(c))


def normalize(text: str, lower: bool = True) -> str:
    """Accent-stripped, whitespace-collapsed, optionally lower-cased (lower=False keeps case for
    the capitalised-only matching of ambiguous keywords)."""
    text = strip_accents(text.translate(_APOSTROPHES))
    if lower:
        text = text.lower()
    return _WS.sub(" ", text).strip()


@dataclass
class Group:
    qid: str
    keywords: List[str]
    name: str = ""
    merged_qids: List[str] = field(default_factory=list)


@dataclass
class Rules:
    blocklist: Set[str] = field(default_factory=set)
    always_match: Set[str] = field(default_factory=set)  # short but distinctive: exempt from capitalised-only


@dataclass(frozen=True)
class Match:
    keyword: str  # normalised
    qids: Tuple[str, ...]
    start: int  # offsets into normalize(text), end is exclusive
    end: int


def load_rules(path: Path = RULES_PATH) -> Rules:
    raw = yaml.safe_load(Path(path).read_text()) or {}
    return Rules(
        blocklist={normalize(w) for w in raw.get("blocklist") or []},
        always_match={normalize(w) for w in raw.get("always_match") or []},
    )


def _is_word_char(c: str) -> bool:
    return c.isalnum()


def _whole_word(text: str, start: int, end: int) -> bool:
    return (start == 0 or not _is_word_char(text[start - 1])) and (end == len(text) or not _is_word_char(text[end]))


def _automaton(patterns: Dict[str, Tuple[str, Tuple[str, ...]]]) -> ahocorasick.Automaton:
    automaton = ahocorasick.Automaton()
    for pattern, value in patterns.items():
        automaton.add_word(pattern, value)
    if patterns:
        automaton.make_automaton()
    return automaton


class MinorityMatcher:
    def __init__(self, groups: Iterable[Group], rules: Optional[Rules] = None):
        rules = rules or Rules()
        qids: Dict[str, Set[str]] = {}
        for g in groups:
            for keyword in {normalize(k) for k in [g.name, *g.keywords] if k} - rules.blocklist - {""}:
                qids.setdefault(keyword, set()).add(g.qid)
        self.keyword_qids: Dict[str, Tuple[str, ...]] = {k: tuple(sorted(v)) for k, v in qids.items()}
        self.ambiguous = {k for k in qids if len(k) <= MAX_AMBIGUOUS_LEN and k not in rules.always_match}
        self._any_case = _automaton({k: (k, v) for k, v in self.keyword_qids.items() if k not in self.ambiguous})
        self._capitalised = _automaton({k[0].upper() + k[1:]: (k, self.keyword_qids[k]) for k in self.ambiguous})

    def find(self, text: str) -> List[Match]:
        cased = normalize(text or "", lower=False)
        matches = []
        for automaton, norm in ((self._any_case, cased.lower()), (self._capitalised, cased)):
            if not len(automaton):  # pyahocorasick cannot search with an empty automaton
                continue
            for last, (keyword, qids) in automaton.iter(norm):
                start, end = last + 1 - len(keyword), last + 1
                if _whole_word(norm, start, end):
                    matches.append(Match(keyword, qids, start, end))
        return matches

    def qids(self, text: str) -> List[str]:
        return sorted({q for m in self.find(text) for q in m.qids})


# ---- loading the group table and the override files --------------------------------------------
def load_groups(
    rows: Iterable[Tuple[str, Sequence[str], str, Sequence[str]]],
    term_overrides: Optional[Dict[str, List[str]]] = None,
    titular_majority: Optional[Set[str]] = None,
) -> List[Group]:
    """rows: (qid, merged_qids, group_name_en, search_keywords) from minorities_raw.

    term_overrides    qid -> extra terms (manual_term_overrides.csv); union-ed in, idempotent
                      with the loader, which already merged them into search_keywords
    titular_majority  QIDs flagged is_titular_majority in titular_majority_overrides.csv; a group
                      whose qid or any merged qid is in the set is dropped (the loader already
                      removes them, this guards against a stale table)
    """
    term_overrides = term_overrides or {}
    titular_majority = titular_majority or set()
    groups = []
    for qid, merged, name, keywords in rows:
        merged = list(merged or [qid])
        if titular_majority & {qid, *merged}:
            continue
        extra = [t for q in {qid, *merged} for t in term_overrides.get(q, [])]
        groups.append(Group(qid=qid, name=name or "", keywords=list(keywords or []) + extra, merged_qids=merged))
    return groups


def read_term_overrides(path: Path) -> Dict[str, List[str]]:
    import csv

    out: Dict[str, List[str]] = {}
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            out.setdefault(row["qid"], []).append(row["term"])
    return out


def read_titular_majority(path: Path) -> Set[str]:
    import csv

    with open(path, newline="", encoding="utf-8") as f:
        return {row["qid"] for row in csv.DictReader(f) if row["is_titular_majority"].strip().lower() == "true"}


def load_groups_from_duckdb(
    db_path: Path,
    term_overrides_csv: Optional[Path] = None,
    titular_csv: Optional[Path] = None,
) -> List[Group]:
    import duckdb

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        rows = con.execute("SELECT qid, merged_qids, group_name_en, search_keywords FROM minorities_raw").fetchall()
    finally:
        con.close()
    return load_groups(
        rows,
        read_term_overrides(term_overrides_csv) if term_overrides_csv else None,
        read_titular_majority(titular_csv) if titular_csv else None,
    )
