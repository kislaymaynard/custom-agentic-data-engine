"""Run a paced, bounded replay with a reader budget change and one process exit."""

import argparse
from dataclasses import asdict, dataclass
import gzip
import importlib.metadata
import json
import multiprocessing
from multiprocessing.connection import wait
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import time

from experiments import weather_benchmark as bench
from experiments.weather_benchmark import BLOCK_ROWS, ROW_BYTES, dump, fingerprint, require


BLOCK_BYTES = BLOCK_ROWS * ROW_BYTES
CREDIT = 256 * 2**20
EXIT = 73


@dataclass(frozen=True)
class Plan:
    interval_ns: int = 25_000_000
    readers: int = 4
    pressure_start: int = 1250
    pressure_end: int = 1575
    failure: int = 4500
    publish_every: int = 25

    def validate(self, count):
        require(0 < self.pressure_start < self.pressure_end < self.failure < count, "invalid phase order")
        require(self.interval_ns > 0 and self.readers > 1 and self.publish_every > 0, "invalid plan")
        require(all(index % self.publish_every == 0 for index in
                    (self.pressure_start, self.pressure_end, self.failure)), "phase boundaries must end on a commit")


def reader(pipe, kernel, path, total, marker):
    bench.init_worker(kernel)
    with pipe:
        while (task := pipe.recv()) is not None:
            index, digest, inject = task
            info, groups = bench.scan(path, index, total, digest)
            if inject:
                info["before_exit_ns"] = time.perf_counter_ns()
                dump(marker, info)
                os._exit(EXIT)
            pipe.send((info, groups))


def sample_memory(pids):
    command = ["ps", "-p", ",".join(map(str, [os.getpid(), *pids])), "-o", "pid=,rss="]
    lines = subprocess.check_output(command, text=True).splitlines()
    sizes = {int(pid): int(kib) * 1024 for pid, kib in (line.split() for line in lines)}
    require(len(sizes) == 1 + len(pids), "missing RSS sample")
    return {"writer_bytes": sizes[os.getpid()], "readers_bytes": sum(sizes[pid] for pid in pids)}


class Replay:
    def __init__(self, plan, path, total, digests, expected, kernel, local):
        self.plan = plan
        self.path = path
        self.count, tail = divmod(total, BLOCK_ROWS)
        require(tail == 0 and self.count % len(digests) == 0, "need complete cycles")
        require(path.stat().st_size == total * ROW_BYTES, "input length changed")
        plan.validate(self.count)
        self.digests = digests
        self.expected = expected
        self.marker = local / "lost-attempt.json"
        self.worker_args = (kernel, path, total, self.marker)
        self.pool = {}
        self.busy = {}
        self.ready = {}
        self.blocks = []
        self.commits = []
        self.failure = None

    def elapsed(self):
        return time.perf_counter_ns() - self.start

    def spawn(self):
        ctx = multiprocessing.get_context("spawn")
        pipe, child = ctx.Pipe()
        process = ctx.Process(target=reader, args=(child, *self.worker_args))
        process.start()
        child.close()
        self.pool[pipe] = process
        return pipe

    def retire(self, pipe, failed=False):
        process = self.pool[pipe]
        if not failed:
            pipe.send(None)
        process.join(timeout=10)
        require(process.exitcode == (EXIT if failed else 0), f"unexpected worker exit {process.exitcode}")
        pipe.close()
        process.close()
        del self.pool[pipe]

    def assign(self, pipe, index, inject):
        stamp = self.elapsed()
        self.busy[pipe] = (index, stamp)
        pipe.send((index, self.digests[index % len(self.digests)], inject))

    def receive(self, pipe):
        index, dispatch = self.busy.pop(pipe)
        pid = self.pool[pipe].pid
        try:
            info, groups = pipe.recv()
        except EOFError:
            detected = self.elapsed()
            self.retire(pipe, failed=True)
            require(self.failure is None and index == self.plan.failure, "unplanned worker loss")
            lost = json.loads(self.marker.read_text())
            require((lost["pid"], lost["index"], lost["rows"]) == (pid, index, BLOCK_ROWS), "wrong failed assignment")
            require(lost["peak_rss_bytes"] <= CREDIT, "lost reader exceeded credit")
            lost["before_exit_ns"] -= self.start
            replacement = self.spawn()
            self.failure = {**lost, "dispatch_ns": dispatch, "detected_ns": detected, "exit_code": EXIT,
                            "replacement_pid": self.pool[replacement].pid}
            self.assign(replacement, index, False)
            return
        require((info["index"], info["pid"], info["rows"]) == (index, pid, BLOCK_ROWS), "wrong worker result")
        require(info["peak_rss_bytes"] <= CREDIT, "reader exceeded credit")
        require(index >= len(self.blocks) and index not in self.ready, "duplicate block")
        require(groups == self.expected[index % len(self.digests)], f"bad groups at block {index}")
        require(sum(fields[0] for fields in groups.values()) == BLOCK_ROWS, "row count mismatch")
        info.update(dispatch_ns=dispatch, scheduled_ns=index * self.plan.interval_ns,
                    received_ns=self.elapsed(), readers=len(self.pool))
        self.ready[index] = info, groups

    def flush(self, engine):
        while len(self.blocks) in self.ready:
            index = len(self.blocks)
            info, groups = self.ready.pop(index)
            digest = self.digests[index % len(self.digests)]
            batch = bench.events_for(groups, index, digest, engine.durable_count)
            engine.append(batch)
            engine.process(len(batch))
            info["append_ns"] = self.elapsed()
            self.blocks.append(info)
            end = index + 1
            if end % self.plan.publish_every == 0 or end == self.count:
                before = self.elapsed()
                engine.publish()
                published = self.elapsed()
                engine.checkpoint()
                checkpoint = self.elapsed()
                for row in self.blocks[len(self.commits) * self.plan.publish_every:]:
                    row["published_ns"] = published
                memory = sample_memory([process.pid for process in self.pool.values()])
                self.commits.append({"end_exclusive": end, "published_ns": published, "publish_ns": published - before,
                                     "checkpoint_ns": checkpoint - published, **memory})
                if end % len(self.digests) == 0:
                    print(self.path.name, f"{end}/{self.count} blocks published in {published / 1e9:.2f}s", flush=True)

    def phase(self, engine, end, allowance):
        readers = allowance // CREDIT
        require(not self.busy and not self.ready, "overlap between budgets")
        while len(self.pool) > readers:
            self.retire(next(reversed(self.pool)))
        while len(self.pool) < readers:
            self.spawn()
        next_index = len(self.blocks)
        while len(self.blocks) < end:
            limit = min(end, len(self.blocks) + 2 * readers)
            for pipe in self.pool:
                if next_index == limit or self.elapsed() < next_index * self.plan.interval_ns:
                    break
                if pipe not in self.busy:
                    self.assign(pipe, next_index, next_index == self.plan.failure)
                    next_index += 1
            timeout = 10
            if next_index < limit and len(self.busy) < readers:
                timeout = max(0, next_index * self.plan.interval_ns - self.elapsed()) / 1e9
            if self.busy:
                for pipe in wait(list(self.busy), timeout=timeout):
                    self.receive(pipe)
                self.flush(engine)
            else:
                require(next_index < limit, "missing ordered block")
                time.sleep(timeout)
            require(all(self.elapsed() - stamp < 30_000_000_000 for _, stamp in self.busy.values()), "reader stalled")

    def run(self, root):
        from custom_engine import DurableEngine

        cpu = bench.cpu_seconds()
        self.start = time.perf_counter_ns()
        try:
            with DurableEngine(root) as engine:
                self.phase(engine, self.plan.pressure_start, self.plan.readers * CREDIT)
                self.phase(engine, self.plan.pressure_end, CREDIT)
                self.phase(engine, self.plan.failure, self.plan.readers * CREDIT)
                self.phase(engine, self.count, self.plan.readers * CREDIT)
                for pipe in list(self.pool):
                    self.retire(pipe)
                require(engine.durable_count == engine.published_count == engine.checkpointed_count
                        == engine.processed_count, "unpublished debt")
                state, counters = engine.state, engine.counters
        finally:
            for pipe, process in self.pool.items():
                process.kill()
                process.join()
                process.close()
                pipe.close()
        elapsed = self.elapsed()
        require(self.failure is not None and len(self.blocks) == self.count, "incomplete run")
        return state, {"elapsed_ns": elapsed, "cpu_seconds": bench.cpu_seconds() - cpu,
                       "writer_peak_rss_bytes": bench.rss(), "engine": counters}


def recovery(blocks, start, interval, window):
    streak = 0
    for row in blocks[start:]:
        delay = row["dispatch_ns"] - row["scheduled_ns"]
        streak = streak + 1 if delay <= interval else 0
        if streak == window:
            return row["index"] - window + 1
    return None


def metrics(blocks, commits, failure, plan, elapsed_ns):
    def profile(start, end):
        rows = blocks[start:end]
        memory = [item for item in commits if start < item["end_exclusive"] <= end]
        dispatch_delays = [row["dispatch_ns"] - row["scheduled_ns"] for row in rows]
        publication = [row["published_ns"] - row["scheduled_ns"] for row in rows]
        return {"blocks": len(rows), "dispatch_lag_ms": bench.percentiles(dispatch_delays),
                "max_dispatch_lag_ms": max(dispatch_delays) / 1e6, "release_to_publish_ms": bench.percentiles(publication),
                "max_release_to_publish_ms": max(publication) / 1e6,
                "peak_sampled_reader_bytes": max(item["readers_bytes"] for item in memory),
                "peak_sampled_combined_bytes": max(item["writer_bytes"] + item["readers_bytes"] for item in memory)}

    first = recovery(blocks, plan.pressure_end, plan.interval_ns, plan.publish_every)
    retried = blocks[plan.failure]
    stamp = failure["before_exit_ns"]
    require(retried["pid"] == failure["replacement_pid"] != failure["pid"], "missing replacement")
    size = len(blocks) * BLOCK_BYTES
    return {
        "input_bytes": size, "bytes_with_retry": size + BLOCK_BYTES, "records": len(blocks) * BLOCK_ROWS,
        "decimal_MB_per_s": size * 1000 / elapsed_ns, "records_per_s": size / ROW_BYTES * 1e9 / elapsed_ns,
        "seconds": elapsed_ns / 1e9, "delta_commits": len(commits),
        "last_release_to_shutdown_ms": (elapsed_ns - blocks[-1]["scheduled_ns"]) / 1e6,
        "reader_peak_bytes": max(row["peak_rss_bytes"] for row in [*blocks, failure]),
        "all": profile(0, len(blocks)), "initial": profile(0, plan.pressure_start),
        "pressure": profile(plan.pressure_start, plan.pressure_end),
        "final": profile(len(blocks) - plan.pressure_start, len(blocks)),
        "recovery_block": first,
        "catchup_seconds": None if first is None else
            (blocks[first]["dispatch_ns"] - blocks[plan.pressure_end - 1]["published_ns"]) / 1e9,
        "worker_loss_ms": {"detection": (failure["detected_ns"] - stamp) / 1e6,
                           "append": (retried["append_ns"] - stamp) / 1e6,
                           "publish": (retried["published_ns"] - stamp) / 1e6},
    }


def check(root, state, expected, digests, cycles, version):
    from collections import Counter
    import hashlib
    from custom_engine import DurableEngine
    from custom_engine.delta_source import DeltaSource
    from deltalake import DeltaTable

    total = cycles * sum(len(group) for group in expected.values())
    sums = Counter()
    counts = Counter()
    for group in expected.values():
        for name, fields in group.items():
            sums[int.from_bytes(name.encode("ascii"), "big")] += fields[-1] * cycles
            counts.update({key: cycles * value for key, value in zip(bench.FIELDS[:-1], fields[:-1], strict=True)})
    require(state == dict(sums), "incorrect live state")
    started = time.perf_counter_ns()
    with DurableEngine(root) as reopened:
        elapsed = time.perf_counter_ns() - started
        require(reopened.state == state and reopened.processed_count == reopened.durable_count
                == reopened.published_count == reopened.checkpointed_count == total, "bad recovered state")
    table = (root / "delta").resolve()
    snapshot = DeltaSource(table, max_versions=version + 1, max_files=version, max_rows=total).snapshot(version)
    custom = snapshot.events
    independent = DeltaTable(str(table))
    require(independent.version() == version, "wrong Delta version")
    rows = sorted(independent.to_pyarrow_table().to_pylist(), key=lambda row: row["seq"])
    require(len(custom) == len(rows) == total, "incorrect summary count")
    seq = 0
    for index in range(len(digests) * cycles):
        original = index % len(digests)
        for element, fields in sorted(expected[original].items()):
            row = rows[seq]
            require(asdict(custom[seq]) == row, "Delta readers disagree")
            require(row["seq"] == seq and row["scheduled_ns"] == 0
                    and row["key"].to_bytes(4, "big").decode("ascii") == element
                    and row["value"] == fields[-1]
                    and json.loads(row["payload"]) == [index, element, *fields[:-1], digests[original]],
                    f"incorrect persisted summary at {seq}")
            seq += 1
    digest = hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {"counts": counts, "elements": len(sums), "summaries": total, "output_sha256": digest,
            "reopen_ms": elapsed / 1e6, "independent_delta": True, "custom_delta": True, "recovered_state": True}


def trial(inputs, local, output, kernel, kind, plan):
    local.mkdir()
    output.mkdir()
    replay = json.loads((inputs / "replay.json").read_text())
    require(fingerprint(inputs / "inputs.json") == replay["base_manifest_sha256"], "base manifest changed")
    base = json.loads((inputs / "inputs.json").read_text())
    expected = bench.reference(inputs, base)
    path = inputs / f"weather.{kind}"
    cycles = replay["cycles"]
    require(replay["files"][path.name]["bytes"] == path.stat().st_size, "wrong file size")
    job = Replay(plan, path, base["rows"] * cycles, base["raw_block_sha256"], expected, kernel, local)
    root = local / "engine"
    state, stats = job.run(root)
    with gzip.open(output / "timings.json.gz", "xt") as raw:
        json.dump({"blocks": job.blocks, "commits": job.commits, "failure": job.failure}, raw)
    result = metrics(job.blocks, job.commits, job.failure, plan, stats["elapsed_ns"])
    checks = check(root, state, expected, job.digests, cycles, len(job.commits))
    dump(output / "result.json", {"format": kind, **stats, **result, "checks": checks})
    print(kind, f"{result['decimal_MB_per_s']:.2f} MB/s, retry to append {result['worker_loss_ms']['append']:.1f} ms",
          checks["output_sha256"], flush=True)


def run(inputs, local, output):
    output.mkdir(parents=True, exist_ok=False)
    local.mkdir(parents=True, exist_ok=False)
    for name in ("replay.json", "inputs.json", "reference.tsv"):
        shutil.copyfile(inputs / name, output / name)
    kernel = bench.compile_kernel(local)
    sources = [*Path("custom_engine").glob("*.py"), *Path("experiments").glob("*weather*.py"),
               Path("custom_engine/weather_kernel.cpp"), Path("experiments/prepare_replay.py"),
               Path("experiments/ghcnd_reference.cpp"), Path("docs/weather-100gb-plan.md"),
               Path("pyproject.toml"), Path("uv.lock")]
    kinds = ("json", "txt")
    dump(output / "run.json", {
        "utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "python": sys.version,
        "platform": platform.platform(), "cpus": os.cpu_count(), "sequence": kinds,
        "plan": asdict(Plan()), "reader_credit_bytes": CREDIT, "block_bytes": BLOCK_BYTES,
        "kernel_sha256": fingerprint(kernel),
        "packages": {name: importlib.metadata.version(name) for name in ("pyarrow", "deltalake")},
        "sha256": {str(path): fingerprint(path) for path in sources},
    })
    digests = set()
    for kind in kinds:
        subprocess.run([sys.executable, "-m", "experiments.weather_stream", "--inputs", str(inputs),
                        "--output", str(output), "--local", str(local), "--child", kind, "--kernel", str(kernel)], check=True)
        result = json.loads((output / kind / "result.json").read_text())
        digests.add(result["checks"]["output_sha256"])
        require(len(digests) == 1, "format outputs differ")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--local", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--kernel", type=Path)
    parser.add_argument("--child", choices=("json", "txt"))
    args = parser.parse_args()
    if args.child:
        trial(args.inputs, args.local / args.child, args.output / args.child, args.kernel, args.child, Plan())
    else:
        run(args.inputs, args.local, args.output)
