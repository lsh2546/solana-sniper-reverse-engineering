"""Stream only the three positive-class members from the remote TAR.

The server ignores HTTP Range requests. Python's streaming TAR mode lets us
close the response immediately after the third leading member instead of
downloading the 41.5 GB archive.
"""

from __future__ import annotations

import argparse
import shutil
import tarfile
import urllib.request
from pathlib import Path

URL = "http://65.21.203.147:48102/half_year_dataset.tar"
WANTED = {
    "bought_deploy_txs.jsonl.gz",
    "bought_deploy_txs_index.parquet",
    "bought_deployers_activity.parquet",
}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)

    found: set[str] = set()
    request = urllib.request.Request(URL, headers={"User-Agent": "sniper-pipeline/1"})
    with urllib.request.urlopen(request, timeout=120) as response:
        with tarfile.open(fileobj=response, mode="r|") as archive:
            for member in archive:
                name = Path(member.name).name
                if name not in WANTED:
                    if found == WANTED:
                        break
                    continue
                source = archive.extractfile(member)
                if source is None:
                    raise RuntimeError(f"Could not read TAR member: {member.name}")
                target = args.output / name
                partial = target.with_suffix(target.suffix + ".partial")
                with partial.open("wb") as destination:
                    shutil.copyfileobj(source, destination, length=8 << 20)
                if partial.stat().st_size != member.size:
                    raise RuntimeError(
                        f"Size mismatch for {name}: {partial.stat().st_size} != {member.size}"
                    )
                partial.replace(target)
                found.add(name)
                print(f"extracted {name} ({member.size:,} bytes)", flush=True)
                if found == WANTED:
                    break

    missing = WANTED - found
    if missing:
        raise RuntimeError(f"Missing TAR members: {sorted(missing)}")


if __name__ == "__main__":
    main()

