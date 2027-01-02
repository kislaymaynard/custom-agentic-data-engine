"""Repeat the unchanged coordinator with a per-launch observer at the restart boundary."""

from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

from agentic_engine.pilot_verify import identity, read_delta, require
from agentic_engine.placement import HOSTS, MIB
from deploy.sprint1.inventory import compare, inventory
from experiments.placement_study import reference, write
from experiments.shard_recovery import CLOCK, trial_order


def observe(trial, contract, fault):
    uri = (trial / "shards.sqlite").resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        require(db.execute("SELECT binding,epoch FROM job").fetchall() == [(identity(contract), 1)],
                "unexpected first epoch")
        db.row_factory = sqlite3.Row
        rows = [dict(r) for r in db.execute("SELECT * FROM attempt ORDER BY id")]
    for row in rows:
        if row["response"] is not None:
            row["response"] = json.loads(row["response"])
    directory = trial / "sink/delta"
    files = {str(p.relative_to(directory)): hashlib.sha256(p.read_bytes()).hexdigest()
             for p in directory.rglob("*") if p.is_file()}
    if fault == "commit":
        groups = [[k, MIB, value] for k, (_, value) in enumerate(contract["reference"])]
        read_delta(trial, identity(contract), groups)
        require(len(rows) == 32 and all(r["state"] == "accepted" for r in rows), "incomplete at commit")
    else:
        require(not files and 1 <= sum(r["state"] == "active" for r in rows) <= 2, "wrong crash point")
    write(trial / "boundary.json", dict(rows=rows, delta=files, measured=CLOCK()))


def run(root):
    root.mkdir(parents=True)
    bindings = json.loads(Path("bindings.json").read_text())
    before = inventory(bindings)
    write(root / "before.json", before)
    expected = [reference(k, 48 if k % 4 == 0 else 1) for k in range(32)]
    for block, mode, fault in trial_order():
        trial = root / f"{block}-{mode}-{fault}"
        trial.mkdir()
        contract = dict(block=block, mode=mode, fault=fault, reference=expected,
                        workers=[before[h]["boot"] for h in HOSTS[:1 if mode == "one" else 2]],
                        credit=MIB if mode in ("one", "serial") else MIB * 2)
        write(trial / "contract.json", contract)
        launches = []
        start = CLOCK()
        for epoch, code in enumerate({"restart": [79, 0], "commit": [80, 0]}.get(fault, [0]), 1):
            with (trial / f"epoch-{epoch}.stderr").open("xb") as log:
                begin = CLOCK()
                proc = subprocess.run([sys.executable, "-m", "experiments.shard_recovery", str(trial)],
                                      stderr=log, timeout=45)
                launches.append(dict(start=begin, stop=CLOCK(), code=proc.returncode))
                require(proc.returncode == code, "unexpected coordinator exit")
            if code:
                observe(trial, contract, fault)
        elapsed = CLOCK() - start
        write(trial / "timing.json", dict(start=start, elapsed_ns=elapsed, launches=launches))
        print(trial.name, round(elapsed / 1e6, 2), flush=True)
    after = inventory(bindings)
    compare(before, after)
    write(root / "after.json", after)


if __name__ == "__main__":
    run(Path("repeat/recovery"))
