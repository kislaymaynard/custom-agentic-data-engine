"""Linux-only, process-isolated fault experiment using a durable per-shard ledger."""

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import ExitStack, contextmanager
import inspect
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import time

from agentic_engine.pilot import export
from agentic_engine.pilot_verify import encode, read_delta, require
from agentic_engine.placement import HOSTS, MIB
from agentic_engine.placement_worker import scan
from agentic_engine.shard_ledger import ShardLedger
from deploy.sprint1.inventory import compare, inventory
from experiments.placement_study import reference, shard, write

CLOCK = time.monotonic_ns
MODES = ("one", "serial", "fixed", "queue")
FAULTS = ("lost", "late", "restart", "commit")
REMOTE = """import hashlib, io, json, os, pathlib, sys, time
MIB = 1048576
""" + inspect.getsource(scan) + """
boot = pathlib.Path('/proc/sys/kernel/random/boot_id').read_text().strip()
print(boot, flush=True)
for seq in range(1, 34):
    line = sys.stdin.buffer.readline(1024)
    if not line:
        break
    ticket = json.loads(line)
    if ticket['boot'] != boot:
        raise ValueError("boot changed")
    k = ticket['key']
    if sys.argv[1] == 'cut' and seq == 4:
        if len(sys.stdin.buffer.read(MIB // 2)) != MIB // 2:
            raise ValueError("short input before injection")
        os.kill(os.getpid(), 9)
    reply = io.BytesIO()
    scan(sys.stdin.buffer, reply, MIB, [(k, 48 if k % 4 == 0 else 1)])
    row = json.loads(reply.getvalue()[1:])
    row['ticket'] = ticket
    if sys.argv[1] == 'lose' and seq == 4:
        del row['result']
        print(json.dumps(row), flush=True)
        os._exit(71)
    print(json.dumps(row), flush=True)
"""


@contextmanager
def worker(i, action):
    cmd = ["ssh", "-T", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes", "-oForwardAgent=no",
           "-oClearAllForwardings=yes", "-oCompression=no", "-oConnectTimeout=10",
           "-oServerAliveInterval=5", "-oServerAliveCountMax=2", HOSTS[i],
           shlex.join(["python3", "-I", "-u", "-c", REMOTE, action])]
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.kill()


def transfer(proc, ticket):
    try:
        proc.stdin.write(encode(ticket) + b"\n")
        require(proc.stdin.write(shard(ticket["key"])) == MIB, "short input")
        proc.stdin.flush()
        raw = proc.stdout.readline(2048)
    except (BrokenPipeError, ConnectionResetError):
        return None
    return json.loads(raw) if raw else None


def dispatch(book, mode, fault, terminate):
    pending = set(range(32)) - book.accepted().keys()
    if not pending:
        return None, []
    active = {}
    turn = 0
    counts = [0, 0]
    late = None
    dead = set()
    with ExitStack() as stack:
        action = {"lost": "lose", "cut": "cut"}.get(fault, "live")
        pipes = [stack.enter_context(worker(i, action if i == 1 else "live"))
                 for i in range(len(book.boots))]
        for i, pipe in enumerate(pipes):
            require(pipe.stdout.readline(128).decode().strip() == book.boots[i], "wrong worker")
        pool = stack.enter_context(ThreadPoolExecutor(2))
        while pending or active:
            busy = {t["worker"] for t in active.values()}
            order = [turn] if mode == "serial" else range(len(pipes))
            for i in order:
                if i in busy or i in dead:
                    continue
                options = pending
                if mode == "fixed" and not dead:
                    options = {k for k in pending if k % 2 == i}
                if not options:
                    continue
                key = min(options)
                ticket = book.issue(key, i)
                pending.remove(key)
                counts[i] += 1
                active[pool.submit(transfer, pipes[i], ticket)] = ticket
                turn = 1 - i
            require(active, "no survivor")
            done, _ = wait(active, timeout=20, return_when=FIRST_COMPLETED)
            require(done, "worker stalled")
            for future in sorted(done, key=lambda f: active[f]["attempt"]):
                ticket = active.pop(future)
                i = ticket["worker"]
                response = future.result()
                target = i == 1 and counts[i] == 4
                if response is None:
                    require(pipes[i].wait(timeout=10) != 0, "premature end of stream")
                    book.finish(ticket, None, "disconnected")
                elif target and fault == "lost":
                    status = pipes[i].wait(timeout=10)
                    require(status == 71, "missing verified loss receipt")
                    book.finish(ticket, response, "lost")
                elif target and fault == "late":
                    book.finish(ticket, response, "revoked")
                    late = ticket, response
                else:
                    if target and fault == "restart":
                        book.check(ticket, response)
                        terminate(79, response)
                    book.finish(ticket, response)
                    continue
                dead.add(i)
                pending.add(ticket["key"])
        for p in pipes:
            try:
                p.stdin.close()
            except BrokenPipeError:
                require(p.poll() is not None, "unexpected broken pipe")
        statuses = [p.wait(timeout=10) for p in pipes]
        expected = {"lost": [0, 71], "cut": [0, 255]}.get(fault, [0] * len(pipes))
        require(statuses == expected, f"worker exits {statuses}")
    return late, statuses


def coordinator(trial):
    contract = json.loads((trial / "contract.json").read_text())
    for k in range(32):
        shard(k)
    with ShardLedger(trial, contract) as book:
        fault = contract["fault"] if book.epoch == 1 else "none"
        start = CLOCK()

        def metrics():
            return dict(pid=os.getpid(), epoch=book.epoch, entered=start, measured=CLOCK(),
                        ledger_ns=book.service_ns, cpu_ns=time.process_time_ns())

        def terminate(code, response=None):
            write(trial / "interruption.json", dict(**metrics(), exit=code, response=response))
            os._exit(code)

        def hook(phase):
            if fault == "commit" and phase == "after_delta_commit":
                terminate(80)

        late, statuses = dispatch(book, contract["mode"], fault, terminate)
        groups = book.groups()
        export(trial, dict(job=book.job, groups=groups), hook)
        published = CLOCK()
        if late:
            book.record_rejection(*late)
            read_delta(trial, book.job, groups)
        write(trial / "complete.json", dict(**metrics(), statuses=statuses, published=published))


def trial_order():
    for block in range(4):
        for mode in MODES[block:] + MODES[:block]:
            yield block, mode, "none"
        for fault in FAULTS:
            for mode in (("queue", "fixed") if block % 2 else ("fixed", "queue")):
                yield block, mode, fault
    for block in range(4):
        for mode in (("queue", "fixed") if block % 2 else ("fixed", "queue")):
            yield block, mode, "cut"


def run(root):
    bindings = json.loads(Path("bindings.json").read_text())
    root.mkdir()
    before = inventory(bindings)
    write(root / "before.json", before)
    expected = [reference(k, 48 if k % 4 == 0 else 1) for k in range(32)]
    for block, mode, fault in trial_order():
        trial = root / f"{block}-{mode}-{fault}"
        trial.mkdir()
        workers = [before[h]["boot"] for h in HOSTS[:1 if mode == "one" else 2]]
        contract = dict(block=block, mode=mode, fault=fault, reference=expected, workers=workers,
                        credit=MIB if mode in ("one", "serial") else 2 * MIB)
        write(trial / "contract.json", contract)
        codes = {"restart": [79, 0], "commit": [80, 0]}.get(fault, [0])
        launches = []
        start = CLOCK()
        for code in codes:
            begin = CLOCK()
            result = subprocess.run([sys.executable, "-m", "experiments.shard_recovery", str(trial)],
                                    timeout=45)
            launches.append(dict(start=begin, stop=CLOCK(), code=result.returncode))
            require(result.returncode == code, f"unexpected coordinator status {result.returncode}")
        elapsed = CLOCK() - start
        write(trial / "timing.json", dict(start=start, elapsed_ns=elapsed, launches=launches))
        print(trial.name, round(elapsed / 1e6, 2), flush=True)
    after = inventory(bindings)
    compare(before, after)
    write(root / "after.json", after)


if __name__ == "__main__":
    if len(sys.argv) == 2:
        coordinator(Path(sys.argv[1]))
    else:
        run(Path("recovery"))
