"""
Staging fingerprint: how a side output says which staging it was computed against.

Side outputs are never cleared when the staging duckdb is rebuilt (a rebuild with another `--limit` or
`--work-cap` leaves the old rows behind). Each enrichment therefore records, in its `_SUCCESS` file, a
fingerprint of the id set it processed, and assemble compares it with the current staging.

A stamp is `{"n": row count, "sum": sum of the ids, "xor": xor of the ids}` (ids are UBIGINT hashes, so
this is a cheap, order-independent digest of the id set: one scan of one 8-byte column, a second or two
for 50M works).

Not covered: a rebuild that keeps every id but changes a text (a resumable enrichment would skip the row).
A new OpenAire dump changes the ids, so the usual cases are caught.
"""

from typing import Dict, Optional

import duckdb

STAMP_KEYS = ("n", "sum", "xor")
Stamp = Dict[str, object]


def staging_stamp(con: duckdb.DuckDBPyConnection, entity: str, catalog: Optional[str] = None) -> Stamp:
    """Stamp of `entity`'s ids in staging (`catalog` = the ATTACH alias when the staging is attached)."""
    table = f"{catalog}.{entity}" if catalog else entity
    n, total, xor = con.execute(f"SELECT count(*), sum(id::HUGEINT), bit_xor(id) FROM {table}").fetchone()
    return {"n": int(n), "sum": str(int(total or 0)), "xor": str(int(xor or 0))}


def same(a: Optional[Stamp], b: Optional[Stamp]) -> bool:
    return bool(a) and bool(b) and all(str(a.get(k)) == str(b.get(k)) for k in STAMP_KEYS)


def describe(stamp: Optional[Stamp]) -> str:
    return "no fingerprint recorded" if not stamp else f"{int(stamp['n']):,} ids"
