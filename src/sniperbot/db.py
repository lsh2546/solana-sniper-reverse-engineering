from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb


def connect(settings: dict[str, Any]) -> duckdb.DuckDBPyConnection:
    """Create a disk-spilling DuckDB connection with bounded memory."""
    temp = Path(settings["temp_directory"])
    temp.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute(f"SET memory_limit='{settings['memory_limit']}'")
    con.execute(f"SET threads={int(settings['threads'])}")
    con.execute(f"SET temp_directory='{temp.as_posix()}'")
    preserve = str(bool(settings.get("preserve_insertion_order", False))).lower()
    con.execute(f"SET preserve_insertion_order={preserve}")
    con.execute("SET enable_progress_bar=true")
    return con


def parquet_scan(path: Path) -> str:
    """Return a SQL scan expression; never materializes the entire file."""
    escaped = path.resolve().as_posix().replace("'", "''")
    return f"read_parquet('{escaped}', union_by_name=true)"

