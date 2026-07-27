from __future__ import annotations

import argparse
import gzip
import hashlib
import json
from pathlib import Path

import pyarrow.parquet as pq
import yaml


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(8 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def jsonl_rows(path: Path) -> tuple[int, int]:
    opener = gzip.open if path.suffix == ".gz" else Path.open
    rows = bad = 0
    with opener(path, "rt", encoding="utf-8") as handle:
        for line in handle:
            rows += 1
            try:
                json.loads(line)
            except json.JSONDecodeError:
                bad += 1
    return rows, bad


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", type=Path, default=Path("configs/data_manifest.yaml"))
    parser.add_argument("--data-root", type=Path, default=Path("work/data"))
    args = parser.parse_args()
    manifest = yaml.safe_load(args.manifest.read_text(encoding="utf-8"))

    failures: list[str] = []
    for name, spec in manifest["files"].items():
        path = args.data_root / name
        if not path.exists():
            print(f"MISSING {name}")
            continue
        size = path.stat().st_size
        rows = None
        bad = 0
        if path.suffix == ".parquet":
            rows = pq.ParquetFile(path).metadata.num_rows
        elif name.endswith((".jsonl", ".jsonl.gz")):
            rows, bad = jsonl_rows(path)
        actual_hash = sha256(path) if spec.get("sha256") else None
        checks = {
            "bytes": size == spec.get("expected_bytes", size),
            "rows": rows == spec.get("expected_rows", rows),
            "sha256": actual_hash == spec.get("sha256", actual_hash),
            "json": bad == 0,
        }
        print(f"{'OK' if all(checks.values()) else 'FAIL'} {name} rows={rows} bytes={size}")
        if not all(checks.values()):
            failures.append(f"{name}: {checks}")
    if failures:
        raise SystemExit("\n".join(failures))


if __name__ == "__main__":
    main()

