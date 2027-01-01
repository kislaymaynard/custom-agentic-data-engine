"""Build two equal-size files from the same unmodified sequence of NOAA GHCN-Daily records."""

import argparse
import gzip
import hashlib
import json
from pathlib import Path
import subprocess
import tarfile
import time


SOURCE_URL = "https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd_all.tar.gz"
ROW_BYTES = 320
BLOCK_ROWS = 50_000
TOTAL_ROWS = 31_250_000


def fingerprint(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def prepare(source, target, rows):
    if rows <= 0:
        raise ValueError("row count must be positive")
    target.mkdir(parents=True, exist_ok=False)
    binary = target / "convert"
    code = Path("experiments/ghcnd_reference.cpp")
    subprocess.run(["clang++", "-O3", "-std=c++17", "-Wall", "-Wextra", "-Werror", str(code), "-o", str(binary)], check=True)
    paths = [target / name for name in ("weather.json", "weather.txt", "reference.tsv")]
    started = time.monotonic()
    remaining = rows
    files_read = 0
    digests = []
    block = bytearray()
    with subprocess.Popen([str(binary), str(rows), str(BLOCK_ROWS), *map(str, paths)], stdin=subprocess.PIPE) as writer:
        with gzip.open(source, "rb") as raw, tarfile.open(mode="r|", fileobj=raw, bufsize=128 * 1024) as archive:
            for member in archive:
                if not member.isfile() or not member.name.endswith(".dly"):
                    continue
                if member.size % 270:
                    raise ValueError(f"nonstandard source rows in {member.name}")
                files_read += 1
                with archive.extractfile(member) as data:
                    available = min(member.size // 270, remaining)
                    while available:
                        count = min(available, BLOCK_ROWS - len(block) // 270)
                        piece = data.read(count * 270)
                        if len(piece) != count * 270:
                            raise ValueError("incomplete tar member")
                        block.extend(piece)
                        remaining -= count
                        available -= count
                        if len(block) == BLOCK_ROWS * 270 or remaining == 0:
                            digests.append(hashlib.sha256(block).hexdigest())
                            writer.stdin.write(block)
                            block.clear()
                            if len(digests) % 50 == 0:
                                print(f"{rows - remaining:,} raw records supplied", flush=True)
                if not remaining:
                    break
        writer.stdin.close()
        if writer.wait() or remaining:
            raise RuntimeError("input preparation incomplete")
    elapsed = time.monotonic() - started
    if any(path.stat().st_size != rows * ROW_BYTES for path in paths[:2]):
        raise ValueError("unexpected output length")
    manifest = {
        "created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "url": SOURCE_URL, "selection": "first complete .dly rows in archive order", "members_read": files_read,
        "source_bytes": source.stat().st_size, "source_sha256": fingerprint(source),
        "rows": rows, "block_rows": BLOCK_ROWS, "row_bytes": ROW_BYTES, "raw_block_sha256": digests,
        "files": {path.name: {"bytes": path.stat().st_size, "sha256": fingerprint(path)} for path in paths},
        "preparation_seconds_excluding_hash_pass": elapsed,
        "code": {str(path): fingerprint(path) for path in (code, Path("experiments/prepare_weather.py"))},
        "compiler": subprocess.check_output(["clang++", "--version"], text=True).splitlines()[0],
    }
    (target / "inputs.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest["files"]), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=TOTAL_ROWS)
    arguments = parser.parse_args()
    prepare(arguments.archive, arguments.output, arguments.rows)
