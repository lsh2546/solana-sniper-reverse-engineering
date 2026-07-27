"""Resume one uncompressed local TAR member into an existing partial file."""

from __future__ import annotations

import argparse
import os
import tarfile
import time
from pathlib import Path


VERIFY_BYTES = 8 << 20
COPY_BYTES = 16 << 20
REPORT_BYTES = 1 << 30


def read_exact(handle, size: int) -> bytes:
    data = handle.read(size)
    if len(data) != size:
        raise EOFError(f"Expected {size} bytes, received {len(data)}")
    return data


def verify_partial(archive, offset: int, output: Path, current: int) -> None:
    if current == 0:
        return
    window = min(VERIFY_BYTES, current)
    with output.open("rb") as partial:
        first_partial = read_exact(partial, window)
        partial.seek(current - window)
        last_partial = read_exact(partial, window)
    archive.seek(offset)
    first_archive = read_exact(archive, window)
    archive.seek(offset + current - window)
    last_archive = read_exact(archive, window)
    if first_partial != first_archive or last_partial != last_archive:
        raise RuntimeError(
            "Existing partial file does not match the TAR member; refusing to append"
        )


def resume(tar_path: Path, member_name: str, output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(tar_path, mode="r:") as tf:
        member = tf.getmember(member_name)
        if not member.isfile():
            raise RuntimeError(f"TAR member is not a regular file: {member_name}")
        expected = member.size
        current = output.stat().st_size if output.exists() else 0
        if current > expected:
            raise RuntimeError(f"Output is larger than member: {current} > {expected}")

        archive = tf.fileobj
        verify_partial(archive, member.offset_data, output, current)
        if current == expected:
            print(f"already_complete bytes={current}", flush=True)
            return

        archive.seek(member.offset_data + current)
        remaining = expected - current
        copied = 0
        next_report = min(REPORT_BYTES, remaining)
        started = time.monotonic()
        with output.open("ab", buffering=0) as destination:
            while copied < remaining:
                block = archive.read(min(COPY_BYTES, remaining - copied))
                if not block:
                    raise EOFError(
                        f"Unexpected TAR EOF after {current + copied} of {expected} bytes"
                    )
                destination.write(block)
                copied += len(block)
                if copied >= next_report:
                    elapsed = max(time.monotonic() - started, 0.001)
                    print(
                        f"resumed={current + copied}/{expected} "
                        f"rate_mib_s={copied / (1 << 20) / elapsed:.1f}",
                        flush=True,
                    )
                    next_report += REPORT_BYTES
            os.fsync(destination.fileno())

    actual = output.stat().st_size
    if actual != expected:
        raise RuntimeError(f"Final size mismatch: {actual} != {expected}")
    print(f"complete member={member_name} bytes={actual}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--tar", type=Path, required=True)
    parser.add_argument("--member", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    resume(args.tar, args.member, args.output)


if __name__ == "__main__":
    main()
