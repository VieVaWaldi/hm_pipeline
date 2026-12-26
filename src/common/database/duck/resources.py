"""
Shared --mem-mb / --threads handling for DuckDB-heavy scripts. The Snakemake rule
passes its own `{resources.mem_mb}` / `{resources.cpus_per_task}`, so the allocation
is declared once, in the rule, instead of hardcoded per script.
"""

import argparse

import duckdb

# DuckDB does not see the Slurm memory limit, and memory_limit only covers its buffer
# manager. The OS and the rest of the process need room below the job's mem_mb.
DUCKDB_MEM_HEADROOM_MB = 40_000

DEFAULT_MEM_MB = 200_000


def add_resource_args(parser: argparse.ArgumentParser, default_threads: int) -> None:
    parser.add_argument(
        "--mem-mb",
        type=int,
        default=DEFAULT_MEM_MB,
        help="Total memory available to this job (matches the SLURM mem_mb). "
        f"DuckDB's own memory_limit is set to this minus {DUCKDB_MEM_HEADROOM_MB} MB of headroom.",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=default_threads,
        help="CPUs available to this job (matches the SLURM cpus_per_task).",
    )


def apply_duckdb_limits(con: duckdb.DuckDBPyConnection, mem_mb: int, threads: int) -> None:
    con.execute(f"SET memory_limit='{mem_mb - DUCKDB_MEM_HEADROOM_MB}MB'")
    con.execute(f"SET threads={threads}")
