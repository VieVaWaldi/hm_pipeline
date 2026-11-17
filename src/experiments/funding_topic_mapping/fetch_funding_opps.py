"""Pulls open/forthcoming Horizon Europe topics (the actual funding opportunities, as opposed to
their parent calls) from the EU Funding & Tenders Portal's SEDIA search API, strips each one's
HTML description into plain-text sections (Scope / Expected Outcome / Expected Impact / everything),
and writes them to funding_opps_raw.json next to this file.

See README.md for the data provider and the API gotcha this works around (every multipart part
must carry Content-Type: application/json, or the server throws a 500 with no further detail).

Usage:
    uv run python -m experiments.funding_topic_mapping.fetch_funding_opps [--n 50] [--page-size 50]
"""

import argparse
import html
import json
import logging
import re
from pathlib import Path
from typing import Dict, List, Optional

import requests

SEDIA_URL = "https://api.tech.ec.europa.eu/search-api/prod/rest/search"
API_KEY = "SEDIA"  # public demo key used by the portal's own UI, not a secret

# type=1: Horizon Europe topics (carry the Scope/Expected Outcome/Expected Impact text we want).
# type=2 (tenders) and 8 (parent calls) have no such description, so left out of this test set.
TYPE_FILTER = ["1"]
STATUS_FORTHCOMING = "31094501"
STATUS_OPEN = "31094502"
STATUS_FILTER = [STATUS_FORTHCOMING, STATUS_OPEN]
LANGUAGE_FILTER = ["en"]

OUT_PATH = Path(__file__).parent / "funding_opps_raw.json"

SECTION_HEADER_RE = re.compile(
    r'<(?:p|span)[^>]*class="topicdescriptionkind"[^>]*>\s*([^<]+?)\s*:?\s*</(?:p|span)>', re.IGNORECASE
)


def strip_tags(text: Optional[str]) -> str:
    if not text:
        return ""
    text = re.sub(r"<[^>]+>", " ", text)
    text = html.unescape(text)
    return re.sub(r"\s+", " ", text).strip()


def split_sections(description_html: str) -> Dict[str, str]:
    """{lower-cased section label: plain text} for a topic's descriptionByte, e.g.
    {"scope": "...", "expected outcome": "...", "technology readiness level": "..."}."""
    if not description_html:
        return {}
    headers = list(SECTION_HEADER_RE.finditer(description_html))
    sections = {}
    for i, m in enumerate(headers):
        label = m.group(1).strip().lower()
        start = m.end()
        end = headers[i + 1].start() if i + 1 < len(headers) else len(description_html)
        sections[label] = strip_tags(description_html[start:end])
    return sections


def _first(metadata: dict, key: str):
    values = metadata.get(key)
    return values[0] if values else None


def extract_opportunity(result: dict) -> dict:
    md = result.get("metadata", {})
    description_html = _first(md, "descriptionByte") or ""
    sections = split_sections(description_html)
    return {
        "identifier": result.get("reference"),
        "call_identifier": _first(md, "callIdentifier"),
        "title": _first(md, "title") or result.get("summary"),
        "deadline_date": _first(md, "deadlineDate"),
        "url": result.get("url"),
        "scope": sections.get("scope", ""),
        "expected_outcome": sections.get("expected outcome", ""),
        "expected_impact": sections.get("expected impact", ""),
        "destination_description": strip_tags(_first(md, "destinationDescription")),
        "full_text": strip_tags(description_html),
        "keywords": md.get("keywords", []),
    }


def fetch_page(page_size: int, page_number: int) -> dict:
    query_filter = {
        "bool": {
            "must": [
                {"terms": {"type": TYPE_FILTER}},
                {"terms": {"status": STATUS_FILTER}},
                {"terms": {"language": LANGUAGE_FILTER}},
            ]
        }
    }
    # Every multipart part needs an explicit application/json Content-Type (incl. "text"), or the
    # server 500s with "An internal error occurred" and no further detail — see README.md. The
    # "text" part's body itself is the literal search string though, NOT JSON-encoded (only "query"
    # is actual JSON) — the Content-Type header is just a marker the server requires to be present.
    response = requests.post(
        SEDIA_URL,
        params={"apiKey": API_KEY, "pageSize": page_size, "pageNumber": page_number},
        files={
            "text": (None, "***", "application/json"),
            "query": (None, json.dumps(query_filter), "application/json"),
        },
        timeout=30,
    )
    response.raise_for_status()
    return response.json()


def fetch_opportunities(n: int, page_size: int) -> List[dict]:
    opportunities, page_number = [], 1
    while len(opportunities) < n:
        page = fetch_page(page_size=page_size, page_number=page_number)
        results = page.get("results", [])
        if not results:
            break
        opportunities.extend(extract_opportunity(r) for r in results)
        logging.info(f"Fetched page {page_number}: {len(results)} results ({len(opportunities)} total)")
        page_number += 1
    return opportunities[:n]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--n", type=int, default=50, help="number of funding opportunities to fetch")
    parser.add_argument("--page-size", type=int, default=50)
    parser.add_argument("--out", type=Path, default=OUT_PATH)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(message)s")
    opportunities = fetch_opportunities(args.n, args.page_size)
    args.out.write_text(json.dumps(opportunities, indent=2, ensure_ascii=False))
    logging.info(f"Wrote {len(opportunities)} funding opportunities to {args.out}")


if __name__ == "__main__":
    main()
