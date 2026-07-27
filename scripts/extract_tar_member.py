"""Extract one member from the official remote TAR without storing the TAR."""

from __future__ import annotations

import argparse
import shutil
import tarfile
import time
import urllib.request
from pathlib import Path

URL = "http://65.21.203.147:48102/half_year_dataset.tar"


class ProgressReader:
    def __init__(self, raw, report_every: int = 1 << 30):
        self.raw = raw
        self.total = 0
        self.next_report = report_every
        self.report_every = report_every
        self.started = time.time()

    def read(self, size=-1):
        data = self.raw.read(size)
        self.total += len(data)
        if self.total >= self.next_report:
            elapsed = max(time.time() - self.started, 0.001)
            print(
                f"streamed={self.total / 2**30:.1f}GiB "
                f"rate={self.total / 2**20 / elapsed:.1f}MiB/s",
                flush=True,
            )
            self.next_report += self.report_every
        return data


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--member", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    partial = args.output.with_suffix(args.output.suffix + ".partial")
    request = urllib.request.Request(URL, headers={"User-Agent": "sniper-pipeline/1"})
    with urllib.request.urlopen(request, timeout=180) as response:
        stream = ProgressReader(response)
        with tarfile.open(fileobj=stream, mode="r|") as archive:
            for member in archive:
                if Path(member.name).name != args.member:
                    continue
                source = archive.extractfile(member)
                if source is None:
                    raise RuntimeError(f"Unreadable member: {member.name}")
                with partial.open("wb") as destination:
                    shutil.copyfileobj(source, destination, length=8 << 20)
                if partial.stat().st_size != member.size:
                    raise RuntimeError(
                        f"Size mismatch: {partial.stat().st_size} != {member.size}"
                    )
                partial.replace(args.output)
                print(
                    f"extracted={args.member} bytes={member.size}",
                    flush=True,
                )
                return
    raise RuntimeError(f"Member not found: {args.member}")


if __name__ == "__main__":
    main()

