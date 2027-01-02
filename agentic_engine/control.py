"""Bounded local control tools; planning proposals never bypass the data gate."""

from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import asdict
import fcntl
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import platform
import random
import re
import sqlite3
import threading
import time

from agentic_engine.coordination import Coordinator, Rejected, build_tasks, digest, execute_task, make_context
from custom_engine import delta_source


SKILL_PATH = Path(__file__).resolve().parents[1] / "skills/execute-bounded-shard/SKILL.md"


def _ready(queue, barrier) -> None:
    queue.put(os.getpid())
    barrier.wait(timeout=30)


def fixture(seed: int = 101, rows: int = 16384) -> tuple[tuple[int, int], ...]:
    generator = random.Random(seed)
    return tuple((generator.randrange(64), generator.randint(-100, 100)) for _ in range(rows))


class ControlPlane:
    """One trusted local namespace and owner; no distributed/publication authority."""

    def __init__(self, workspace: Path, datasets: dict | None = None, skill_path: Path = SKILL_PATH, fault_hook=None):
        self.workspace = workspace.resolve()
        self.workspace.mkdir(parents=True, exist_ok=True)
        self._lock_file = (self.workspace / "owner.lock").open("a+")
        try:
            fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self._lock_file.close()
            raise Rejected("control workspace already has an owner") from None
        self._mutex = threading.RLock()
        self._fault_hook = fault_hook or (lambda phase: None)
        self._skill_path = skill_path
        configured = {"demo-101": fixture()} if datasets is None else dict(datasets)
        self._source_cuts = {name: source.cursor for name, source in configured.items() if isinstance(source, delta_source.DeltaSnapshot)}
        self._datasets = {name: source.pairs() if isinstance(source, delta_source.DeltaSnapshot) else source for name, source in configured.items()}
        self._contexts = {name: make_context(rows, snapshot_id=name if name not in self._source_cuts else f"{name}@delta:{digest(self._source_cuts[name])}") for name, rows in self._datasets.items()}
        self._database = sqlite3.connect(self.workspace / "control.sqlite", check_same_thread=False)
        self._database.execute("PRAGMA journal_mode=WAL")
        self._database.execute("PRAGMA synchronous=FULL")
        self._database.executescript("""
            CREATE TABLE IF NOT EXISTS plans (identity TEXT PRIMARY KEY, payload TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS jobs (identity TEXT PRIMARY KEY, plan TEXT NOT NULL, status TEXT NOT NULL, receipt TEXT);
            CREATE TABLE IF NOT EXISTS observations (sequence INTEGER PRIMARY KEY AUTOINCREMENT, context TEXT NOT NULL, payload TEXT NOT NULL);
        """)
        with self._database:
            self._database.execute("UPDATE jobs SET status='interrupted' WHERE status='running'")

    def close(self) -> None:
        with self._mutex:
            self._database.close()
            fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_UN)
            self._lock_file.close()

    def skill(self) -> dict:
        files = [Path(__file__), Path(__file__).with_name("coordination.py"), Path(delta_source.__file__), Path(delta_source.__file__).with_name("engine.py"), self._skill_path]
        identity = digest({str(path.name): hashlib.sha256(path.read_bytes()).hexdigest() for path in files})
        return {"name": "execute-bounded-shard", "version": "0.2.0", "digest": identity, "instructions_uri": "data://skills/execute-bounded-shard", "operator": "keyed_python_integer_sum", "allowed_workers": [1, 2, 4], "max_rows": 65536, "max_tasks": 64, "authority": "instructions are advisory; execution gate is mandatory"}

    def _cut(self, name: str) -> dict | None:
        cursor = self._source_cuts.get(name)
        return asdict(cursor) if cursor is not None else None

    def catalog(self) -> dict:
        return {"datasets": [{"id": name, "rows": len(self._datasets[name]), "snapshot_digest": context.snapshot_digest, "source_cut": self._cut(name)} for name, context in self._contexts.items()], "scope": "preconfigured immutable fixtures or materialized pinned Delta cuts; no arbitrary paths or continuous watcher"}

    def propose(self, dataset_id: str, workers: int, chunk_size: int, skill_digest: str) -> dict:
        with self._mutex:
            if dataset_id not in self._contexts:
                raise Rejected("unknown dataset handle")
            if type(workers) is not int or workers not in (1, 2, 4):
                raise Rejected("worker count must be 1, 2 or 4")
            if type(chunk_size) is not int or not 256 <= chunk_size <= 16384:
                raise Rejected("chunk size must be an integer from 256 to 16384")
            skill = self.skill()
            if skill_digest != skill["digest"]:
                raise Rejected("skill content changed or is not approved")
            count = len(self._datasets[dataset_id])
            tasks = (count + chunk_size - 1) // chunk_size
            if not 1 <= count <= skill["max_rows"] or not workers <= tasks <= skill["max_tasks"]:
                raise Rejected("input/task budget cannot support the proposal")
            context = self._contexts[dataset_id]
            scope = {"snapshot": asdict(context), "skill": skill_digest, "python": platform.python_version(), "platform": platform.platform(), "cpu_count": os.cpu_count()}
            scope["source_cut"] = self._cut(dataset_id)
            plan = {"dataset_id": dataset_id, "workers": workers, "chunk_size": chunk_size, "task_count": tasks, "rows": count, "scope": scope}
            identity = digest(plan)
            existing = self._database.execute("SELECT 1 FROM plans WHERE identity=?", (identity,)).fetchone()
            if existing is None and self._database.execute("SELECT count(*) FROM plans").fetchone()[0] >= 64:
                raise Rejected("plan retention limit reached; use a new research workspace")
            with self._database:
                self._database.execute("INSERT OR IGNORE INTO plans VALUES (?,?)", (identity, json.dumps(plan, sort_keys=True)))
            return {"plan_id": identity, "dataset_id": dataset_id, "workers": workers, "task_count": tasks, "rows": count, "context_digest": digest(scope), "status": "proposal_only"}

    def _plan(self, identity: str) -> dict:
        row = self._database.execute("SELECT payload FROM plans WHERE identity=?", (identity,)).fetchone()
        if row is None:
            raise Rejected("unknown plan handle")
        plan = json.loads(row[0])
        if digest(plan) != identity:
            raise Rejected("stored plan content changed")
        return plan

    def memory(self, plan_id: str) -> dict:
        with self._mutex:
            scope = digest(self._plan(plan_id)["scope"])
            entries = self._database.execute("SELECT payload FROM observations WHERE context=? ORDER BY sequence DESC LIMIT 8", (scope,)).fetchall()
            return {"context_digest": scope, "observations": [json.loads(row[0]) for row in entries], "authority": "advisory only; observations cannot approve or skip verification"}

    def receipt(self, request_id: str) -> dict:
        with self._mutex:
            row = self._database.execute("SELECT status,receipt FROM jobs WHERE identity=?", (request_id,)).fetchone()
            if row is None:
                raise Rejected("unknown request identity")
            result = None if row[1] is None else json.loads(row[1])
            if row[0] == "completed":
                self._check_artifact(result)
            return {"status": row[0], "receipt": result}

    def _check_artifact(self, receipt: dict) -> None:
        name = receipt["artifact_name"]
        if re.fullmatch(r"[a-f0-9]{64}\.json", name) is None:
            raise Rejected("invalid stored artifact identity")
        path = self.workspace / name
        if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != receipt["artifact_sha256"]:
            raise Rejected("completed artifact is unavailable or changed; do not silently rerun")

    def execute(self, plan_id: str, request_id: str) -> dict:
        with self._mutex:
            if type(request_id) is not str or re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", request_id) is None:
                raise Rejected("request identity must be 1–64 safe characters")
            plan = self._plan(plan_id)
            previous = self._database.execute("SELECT plan,status,receipt FROM jobs WHERE identity=?", (request_id,)).fetchone()
            if previous is not None:
                if previous[0] != plan_id:
                    raise Rejected("request identity conflicts with another plan")
                if previous[1] != "completed":
                    raise Rejected("prior attempt is not complete; inspect its status rather than blindly retrying")
                receipt = json.loads(previous[2])
                self._check_artifact(receipt)
                return receipt
            if self._database.execute("SELECT count(*) FROM jobs").fetchone()[0] >= 32:
                raise Rejected("job retention limit reached; use a new research workspace")
            if plan["scope"]["skill"] != self.skill()["digest"]:
                raise Rejected("skill changed since proposal")
            dataset_id = plan["dataset_id"]
            if (dataset_id not in self._contexts
                    or plan["scope"]["snapshot"] != asdict(self._contexts[dataset_id])
                    or digest(plan["scope"]["source_cut"]) != digest(self._cut(dataset_id))):
                raise Rejected("source changed since proposal")
            with self._database:
                self._database.execute("INSERT INTO jobs VALUES (?,?,?,NULL)", (request_id, plan_id, "running"))
            self._fault_hook("running_committed")
            try:
                result = self._run(plan_id, request_id, plan)
                observation = {"request_id": request_id, "workers": plan["workers"], "chunk_size": plan["chunk_size"], "elapsed_ns": result["elapsed_ns"], "verified": True, "receipt_uri": result["receipt_uri"]}
                with self._database:
                    self._database.execute("UPDATE jobs SET status='completed',receipt=? WHERE identity=?", (json.dumps(result, sort_keys=True), request_id))
                    self._database.execute("INSERT INTO observations(context,payload) VALUES (?,?)", (digest(plan["scope"]), json.dumps(observation, sort_keys=True)))
                    self._database.execute("DELETE FROM observations WHERE sequence NOT IN (SELECT sequence FROM observations ORDER BY sequence DESC LIMIT 64)")
                    self._fault_hook("receipt_transaction_uncommitted")
            except Exception:
                with self._database:
                    self._database.execute("UPDATE jobs SET status='failed' WHERE identity=?", (request_id,))
                raise
            self._fault_hook("receipt_committed_before_response")
            return result

    def _run(self, plan_id: str, request_id: str, plan: dict) -> dict:
        started = time.perf_counter_ns()
        rows = self._datasets[plan["dataset_id"]]
        context = self._contexts[plan["dataset_id"]]
        tasks = build_tasks(context, rows, plan["chunk_size"])
        coordinator = Coordinator(rows, context, tasks)
        process_context = multiprocessing.get_context("spawn")
        queue = process_context.Queue()
        barrier = process_context.Barrier(plan["workers"])
        pids = []
        try:
            with ProcessPoolExecutor(max_workers=plan["workers"], mp_context=process_context, initializer=_ready, initargs=(queue, barrier)) as pool:
                futures = [pool.submit(execute_task, task, rows[task.start:task.end]) for task in tasks]
                started_pids = sorted(queue.get(timeout=30) for _ in range(plan["workers"]))
                for future in as_completed(futures):
                    result = future.result(timeout=30)
                    coordinator.accept(result)
                    pids.append(result.worker_pid)
        finally:
            queue.close()
            queue.join_thread()
        verified = coordinator.release()
        artifact_id = digest({"plan": plan_id, "request": request_id})
        path = self.workspace / f"{artifact_id}.json"
        encoded = json.dumps({"context": asdict(verified.context), "groups": verified.groups}, sort_keys=True).encode()
        with path.open("xb") as destination:
            destination.write(encoded)
            destination.flush()
            os.fsync(destination.fileno())
        directory = os.open(self.workspace, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        self._fault_hook("artifact_durable")
        return {"plan_id": plan_id, "request_id": request_id, "context_digest": digest(plan["scope"]), "snapshot_digest": context.snapshot_digest, "source_cut": plan["scope"]["source_cut"], "skill_digest": plan["scope"]["skill"], "status": "verified_local_artifact", "receipt_uri": f"data://receipts/{request_id}", "artifact_name": path.name, "artifact_sha256": hashlib.sha256(encoded).hexdigest(), "rows": len(rows), "task_count": len(tasks), "started_worker_pids": started_pids, "data_worker_pids": sorted(set(pids)), "elapsed_ns": time.perf_counter_ns() - started, "validation_ns": coordinator.validation_ns, "output_digest": digest(verified.groups), "scope": "trusted local integer sum; not a Delta commit or distributed guarantee"}
