"""One bounded scan worker. Sent as Python source over a registered SSH session."""

import hashlib
import json
from pathlib import Path
import resource
import sys
import time

MIB = 1 << 20


def scan(source, reply, limit, work):
    if limit not in (65536, MIB) or not 1 <= len(work) <= 32:
        raise ValueError("invalid scan budget")
    peak = 0
    for key, bins in work:
        if bins not in (1, 48) or not 0 <= key < 32:
            raise ValueError("invalid shard")
        total = cpu = 0
        digest = hashlib.sha256()
        for _ in range(MIB // limit):
            data = source.read(limit)
            if len(data) != limit:
                raise ValueError("short frame")
            peak = max(peak, len(data))
            digest.update(data)
            begin = time.perf_counter_ns()
            total += sum((j + 1) * data.count(j) for j in range(bins))
            cpu += time.perf_counter_ns() - begin
            del data
            reply.write(b"+")
            reply.flush()
        record = dict(key=key, bins=bins, result=total, compute_ns=cpu, digest=digest.hexdigest())
        reply.write(json.dumps(record).encode() + b"\n")
        reply.flush()
    return peak


if __name__ == "__main__":
    print(Path("/proc/sys/kernel/random/boot_id").read_text().strip(), flush=True)
    peak = scan(sys.stdin.buffer, sys.stdout.buffer, int(sys.argv[1]), json.loads(sys.argv[2]))
    print(json.dumps(dict(peak=peak, rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)))
