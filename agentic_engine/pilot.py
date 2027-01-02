"""Run a bounded local or two-host exchange, with the coordinator as sole Delta writer."""

import argparse
from contextlib import ExitStack
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import select
import shlex
import subprocess
import sys
import time
import uuid

from agentic_engine import pilot_worker
from agentic_engine.pilot_journal import Fenced, Journal
from agentic_engine.pilot_verify import encode, identity, read_delta, require, verify
from custom_engine import DurableEngine, Event


WORKER = Path(pilot_worker.__file__)
FAULTS = ("none", "worker-exit", "delayed-result")


def write_record(path, obj):
    temp = path.with_suffix(".tmp")
    with temp.open("wb") as out:
        out.write(encode(obj) + b"\n")
        out.flush()
        os.fsync(out.fileno())
    os.replace(temp, path)
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def log(root, event, **details):
    with (root / "trace.jsonl").open("ab") as trace:
        trace.write(encode({"event": event, "ns": time.monotonic_ns(), **details}) + b"\n")
        trace.flush()
        os.fsync(trace.fileno())


def remaining(deadline):
    seconds = (deadline - time.monotonic_ns()) / 1e9
    if seconds <= 0:
        raise TimeoutError("assignment deadline")
    return seconds


def collect(workers, deadline):
    """Observe every channel, including EOF on a peer of a blocked listener."""
    pending = {w.process.stdout.fileno(): slot for slot, w in enumerate(workers)}
    frames = [bytearray() for _ in workers]
    results = [None] * len(workers)
    while pending:
        ready, _, _ = select.select(list(pending), [], [], remaining(deadline))
        if not ready:
            raise TimeoutError("worker did not respond")
        for fd in ready:
            slot = pending[fd]
            frame = frames[slot]
            part = os.read(fd, 65537 - len(frame))
            if not part:
                raise EOFError("worker disconnected")
            frame.extend(part)
            require(len(frame) <= 65536, "oversized worker message")
            if frame.endswith(b"\n"):
                obj = json.loads(frame)
                require(frame == encode(obj) + b"\n", "invalid control frame")
                results[slot] = obj
                del pending[fd]
    return results


class Worker:
    """SSH or a local subprocess carries bounded control frames only."""

    def __init__(self, stack, host, path, source):
        command = [sys.executable, "-I", "-u", "-c", source]
        if host:
            command = ["ssh", "-T", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes",
                       "-oForwardAgent=no", "-oClearAllForwardings=yes", "-oConnectTimeout=10",
                       "-oServerAliveInterval=5", "-oServerAliveCountMax=3",
                       host, "python3 -I -u -c " + shlex.quote(source)]
        self.process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=stack.enter_context(path.open("xb")), bufsize=0)
        stack.callback(self.close)
        self.host = host or "localhost"

    def receive(self, deadline):
        return collect([self], deadline)[0]

    def register(self, deadline):
        hello = self.receive(deadline)
        require(hello["v"] == 1 and hello["type"] == "hello" and hello["boot"], "bad registration")
        self.cert = hello["cert"]
        return dict(host=self.host, session=hello["session"], boot=hello["boot"], pid=hello["pid"])

    def send(self, task):
        data = memoryview(encode(task) + b"\n")
        while data:
            sent = self.process.stdin.write(data)
            if not sent:
                raise EOFError("assignment failed")
            data = data[sent:]
        self.process.stdin.close()

    def close(self):
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait()
        self.process.stdin.close()
        self.process.stdout.close()


def attempt(journal, hosts, source, reason, inject):
    root, plan = journal.root, journal.plan
    timeout = plan["lease_seconds"]
    with ExitStack() as stack:
        workers = [Worker(stack, h, root / f"worker-{uuid.uuid4().hex}.stderr", source) for h in hosts]
        ready_by = time.monotonic_ns() + 30_000_000_000
        registrations = [w.register(ready_by) for w in workers]
        owners = [r["session"] for r in registrations]
        require(len(set(owners)) == len(workers), "duplicate session")
        if plan["transport"] == "ssh":
            boots = {r["boot"] for r in registrations} | {plan["coordinator_boot"]}
            require(len(boots) == len(workers) + 1, "SSH workers require distinct boot IDs")
        epoch, until = journal.issue(registrations, timeout, reason)
        log(root, "issued", epoch=epoch, registrations=registrations, deadline_ns=until)
        bulk = plan.get("operator") == "row-shuffle-v1"
        n, count, port = len(workers), plan["bytes"] // (256 if bulk else 16), plan["port"]
        try:
            for i, w in enumerate(workers):
                task = dict(v=1, job=journal.job, epoch=epoch, slot=i, owners=owners,
                            start=i * count // n, end=(i + 1) * count // n, seed=plan["seed"])
                if bulk:
                    task.update({key: plan[key] for key in ("operator", "policy", "profile")})
                if n == 2:
                    task.update(ip=plan["address"], port=port, peer_cert=workers[1-i].cert,
                                timeout=timeout, exit_mid_exchange=inject == "worker-exit" and i == 1)
                w.send(task)
                if n == 2 and i == 0:
                    ready = w.receive(until)
                    require(ready["type"] == "ready" and (port == 0 or port == ready["port"]), "listener error")
                    port = ready["port"]
            results = collect(workers, until)
            for w in workers:
                require(w.process.wait(timeout=remaining(until)) == 0, "unclean worker exit")
            require(inject != "worker-exit", "missing injected exit")
            return epoch, results, None
        except (EOFError, BrokenPipeError, TimeoutError, subprocess.TimeoutExpired) as error:
            statuses = []
            for worker in workers:
                try:
                    statuses.append(worker.process.wait(timeout=1))
                except subprocess.TimeoutExpired:
                    statuses.append(None)
            log(root, "interrupted", epoch=epoch, statuses=statuses, error=type(error).__name__)
            if n != 2 or bulk:
                raise
            if inject == "worker-exit":
                require(statuses[1] == 73, "injection not observed")
                return epoch, None, 0
            if inject != "none" or plan["transport"] != "ssh":
                raise
            if statuses.count(255) == 1:
                return epoch, None, 1 - statuses.index(255)
            raise


def export(root, decision, hook):
    """Reconcile the durable decision into a separate, single-writer local Delta table."""
    rows = [Event(i, key, total, 0, encode({"count": n, "job": decision["job"]}).decode())
            for i, (key, n, total) in enumerate(decision["groups"])]
    with DurableEngine(root / "sink", fault_hook=hook) as engine:
        if not engine.durable_count:
            engine.append(rows)
        require(engine.matches_input(rows), "sink WAL disagrees with decision")
        engine.process(len(rows))
        engine.publish()
    read_delta(root, decision["job"], decision["groups"])


def run(root, *, size=16 * 1024**2, seed=101, workers=2, hosts=None, address="127.0.0.1",
        port=0, lease_seconds=120, fault="none", resume=False, hook=lambda _phase: None,
        profile=None, policy=None):
    root = Path(root).resolve()
    source = WORKER.read_bytes()
    if resume:
        plan = json.loads((root / "plan.json").read_text())
        require((root / "authority.sqlite").is_file(), "missing coordinator history")
        if hosts is not None:
            require(isinstance(hosts, list) and all(re.fullmatch("[A-Za-z0-9][A-Za-z0-9_.-]{0,126}", h)
                                                   for h in hosts), "invalid SSH aliases")
        require(plan["worker_sha256"] == hashlib.sha256(source).hexdigest(), "worker build changed")
        require(plan["hosts"] == hosts, "supply the original SSH aliases on resume")
        require(plan["coordinator_boot"] == pilot_worker.boot_id(), "coordinator boot changed")
    else:
        require(workers in (1, 2) and fault in FAULTS and (workers == 2 or fault == "none"), "invalid mode")
        bulk = policy is not None or profile is not None
        if bulk:
            require(workers == 2 and fault == "none" and policy in ("key", "stripe", "adaptive")
                    and profile in ("uniform", "hot", "shift", "heldout"), "bad shuffle plan")
            require(type(size) is int and 2**21 <= size <= 2**31 and size % 2**21 == 0, "bad shuffle size")
        else:
            require(type(size) is int and 4096 <= size <= 1_000_000_000 and size % 32 == 0, "bad size")
        require(type(seed) is int and 0 <= seed < 2**31, "bad seed")
        require(type(lease_seconds) is int and 1 <= lease_seconds <= 900, "bad lease")
        if hosts is not None:
            require(isinstance(hosts, list) and len(hosts) == workers == len(set(hosts))
                    and all(re.fullmatch("[A-Za-z0-9][A-Za-z0-9_.-]{0,126}", h)
                            and h != "coordinator" for h in hosts), "use distinct SSH aliases")
            ip = ipaddress.IPv4Address(address)
            require(ip.is_private and not ip.is_loopback and not ip.is_unspecified
                    and 1024 <= port <= 65535, "use a private IPv4 address and fixed port")
        else:
            require(address == "127.0.0.1" and port == 0, "local transport is loopback only")
        plan = dict(operator="integer-pairs-v1", bytes=size, seed=seed, workers=workers, hosts=hosts,
                    address=address, port=port, lease_seconds=lease_seconds, fault=fault,
                    transport="ssh" if hosts else "loopback", coordinator_boot=pilot_worker.boot_id(),
                    worker_sha256=hashlib.sha256(source).hexdigest())
        if bulk:
            plan.update(operator="row-shuffle-v1", policy=policy, profile=profile)
        root.mkdir(parents=True, exist_ok=False)
        write_record(root / "plan.json", plan)
    with Journal(root, plan) as journal:
        decision = journal.decision()
        if decision is None:
            targets = plan["hosts"] or [None] * plan["workers"]
            code = source.decode()
            old, results, survivor = attempt(journal, targets, code, "reassigned", plan["fault"])
            epoch = old
            if survivor is not None:
                epoch, results, _ = attempt(journal, [targets[survivor]], code, "worker_lost", "none")
            elif plan["fault"] == "delayed-result":
                # Hold a complete, otherwise valid response until the lease has been replaced.
                verify(plan, old, journal.history()[-1]["registrations"], results)
                withheld = results
                epoch, results, _ = attempt(journal, [targets[0]], code, "reassigned", "none")
                try:
                    journal.commit(old, withheld)
                except Fenced:
                    log(root, "delayed_rejected", epoch=old, current=epoch, results=withheld)
                else:
                    raise AssertionError("stale epoch committed")
            decision = journal.commit(epoch, results)
            hook("decision_durable")
            require(journal.commit(epoch, results) == decision, "acknowledgement replay mismatch")
        else:
            expected = verify(plan, decision["epoch"], decision["registrations"], decision["results"])
            require(decision["job"] == identity(plan) and decision["groups"] == expected, "wrong decision")
        export(root, decision, hook)
        report = dict(**decision, history=journal.history(), coordinator_boot=plan["coordinator_boot"],
                      transport=plan["transport"], delta_version=1)
        write_record(root / "report.json", report)
        log(root, "verified", epoch=decision["epoch"], job=journal.job)
        return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--size", type=int, default=16 * 1024**2, help="logical bytes, multiple of 2 MiB for shuffle")
    parser.add_argument("--profile", choices=("uniform", "hot", "shift", "heldout"))
    parser.add_argument("--policy", choices=("key", "stripe", "adaptive"))
    parser.add_argument("--seed", type=int, default=101)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--hosts", nargs="+", help="preconfigured SSH aliases in slot order")
    parser.add_argument("--address", default="127.0.0.1", help="listener IPv4 on worker A")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--lease-seconds", type=int, default=120)
    parser.add_argument("--fault", choices=FAULTS, default="none")
    parser.add_argument("--resume", action="store_true", help="same boot, reuse existing job and source contract")
    result = run(**vars(parser.parse_args()))
    print(json.dumps({k: result[k] for k in ("job", "epoch", "delta_version", "transport")}))
