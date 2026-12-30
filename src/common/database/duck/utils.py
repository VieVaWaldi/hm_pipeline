from pathlib import Path
from typing import Any

import duckdb


def get_size_log(source: Path, db: Path) -> str:
    db_size_mb = db.stat().st_size / (1024**2)
    source_size_mb = source.stat().st_size / (1024**2)
    compression_ratio = source_size_mb / db_size_mb
    return f"Compression: {source_size_mb:.1f} MB -> {db_size_mb:.1f} MB ({compression_ratio:.2f}x)"


def fetch_value(con: duckdb.DuckDBPyConnection, sql: str) -> Any:
    """First column of the first row."""
    return con.execute(sql).fetchone()[0]


def sql_str(value: Any) -> str:
    """The value as an SQL string literal, for the places that take no parameters (ATTACH, SET, read_parquet)."""
    return "'" + str(value).replace("'", "''") + "'"
