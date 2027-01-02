"""Deterministic local task roles; no LLM, MCP transport or durable coordinator.

Content digests identify values. They are not semantic proofs or credentials.
Workers and coordinator run trusted local code; full recomputation is the oracle.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, is_dataclass, replace
import hashlib
import inspect
from itertools import groupby
import json
import os
import time


Rows = tuple[tuple[int, int], ...]


class Rejected(ValueError):
    pass


def digest(value: object) -> str:
    if is_dataclass(value) and not isinstance(value, type):
        value = asdict(value)
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


PLAN_DIGEST = digest({"operator": "keyed_integer_sum", "version": 1, "overflow": "python_integers"})


def _worker_groups(rows: Rows) -> Rows:
    totals: dict[int, int] = {}
    for key, value in rows:
        totals[key] = totals.get(key, 0) + value
    return tuple(sorted(totals.items()))


SKILL_DIGEST = digest({"name": "dictionary_group_sum", "version": 1, "source": inspect.getsource(_worker_groups)})


def reference_aggregate(rows: Rows) -> Rows:
    ordered = sorted(rows, key=lambda row: row[0])
    return tuple(
        (key, sum(value for _, value in group))
        for key, group in groupby(ordered, key=lambda row: row[0])
    )


def _validate_rows(rows: Rows) -> None:
    if not isinstance(rows, tuple):
        raise Rejected("snapshot rows must be an immutable tuple")
    if any(
        not isinstance(row, tuple)
        or len(row) != 2
        or any(type(value) is not int for value in row)
        for row in rows
    ):
        raise Rejected("rows must contain integer key/value pairs")


@dataclass(frozen=True)
class Context:
    tenant: str
    snapshot_id: str
    snapshot_digest: str
    plan_digest: str
    skill_digest: str


@dataclass(frozen=True)
class Task:
    task_id: str
    context: Context
    start: int
    end: int
    epoch: int
    input_digest: str


@dataclass(frozen=True)
class Result:
    task: Task
    row_count: int
    groups: Rows
    input_digest: str
    output_digest: str
    worker_pid: int
    duration_ns: int = 0


@dataclass(frozen=True)
class VerifiedRun:
    context: Context
    rows: int
    groups: Rows
    task_ids: tuple[str, ...]
    result_digests: tuple[str, ...]


def make_context(rows: Rows, snapshot_id: str = "snapshot", tenant: str = "local") -> Context:
    _validate_rows(rows)
    if type(snapshot_id) is not str or type(tenant) is not str or not snapshot_id or not tenant:
        raise Rejected("snapshot and tenant identities must be nonempty")
    return Context(tenant, snapshot_id, digest(rows), PLAN_DIGEST, SKILL_DIGEST)


def _task_identity(context: Context, start: int, end: int, input_digest: str) -> str:
    return digest({"context": asdict(context), "start": start, "end": end, "input_digest": input_digest})


def build_tasks(context: Context, rows: Rows, chunk_size: int, epoch: int = 1) -> tuple[Task, ...]:
    if type(chunk_size) is not int or chunk_size < 1:
        raise Rejected("chunk size must be a positive integer")
    if type(epoch) is not int or epoch < 0:
        raise Rejected("epoch must be a nonnegative integer")
    tasks = []
    for start in range(0, len(rows), chunk_size):
        end = min(start + chunk_size, len(rows))
        input_digest = digest(rows[start:end])
        task_id = _task_identity(context, start, end, input_digest)
        tasks.append(Task(task_id, context, start, end, epoch, input_digest))
    return tuple(tasks)


def validate_coverage(tasks: tuple[Task, ...], row_count: int) -> None:
    if type(row_count) is not int or row_count < 0:
        raise Rejected("row count must be a nonnegative integer")
    if len({task.task_id for task in tasks}) != len(tasks):
        raise Rejected("duplicate task identity in manifest")
    if len({task.context for task in tasks}) > 1:
        raise Rejected("task manifest mixes contexts")
    cursor = 0
    for task in sorted(tasks, key=lambda item: item.start):
        if type(task.start) is not int or type(task.end) is not int:
            raise Rejected("range endpoints must be integers")
        if task.start != cursor or task.end <= task.start or task.end > row_count:
            raise Rejected("task ranges have missing, overlapping or invalid coverage")
        cursor = task.end
    if cursor != row_count:
        raise Rejected("task manifest has incomplete coverage")


def execute_task(task: Task, rows: Rows) -> Result:
    started = time.perf_counter_ns()
    input_digest = digest(rows)
    if len(rows) != task.end - task.start or input_digest != task.input_digest:
        raise Rejected("worker input does not match immutable range")
    groups = _worker_groups(rows)
    output_digest = digest(groups)
    return Result(task, len(rows), groups, input_digest, output_digest, os.getpid(), time.perf_counter_ns() - started)


def _result_identity(result: Result) -> str:
    return digest({
        "task": asdict(result.task),
        "row_count": result.row_count,
        "groups": result.groups,
        "input_digest": result.input_digest,
        "output_digest": result.output_digest,
    })


class Coordinator:
    """One in-process authority over a fixed manifest and trusted reference data."""

    def __init__(self, rows: Rows, context: Context, tasks: tuple[Task, ...]):
        _validate_rows(rows)
        if context.snapshot_digest != digest(rows):
            raise Rejected("coordinator snapshot content mismatch")
        if context.plan_digest != PLAN_DIGEST or context.skill_digest != SKILL_DIGEST:
            raise Rejected("unsupported plan or skill version")
        validate_coverage(tasks, len(rows))
        self.context = context
        self.rows = rows
        self._tasks = {task.task_id: task for task in sorted(tasks, key=lambda item: item.start)}
        self._accepted: dict[str, Result] = {}
        self._identities: dict[str, str] = {}
        self.validation_ns = 0
        self.reference_rows = 0
        self._reference: dict[str, Rows] = {}
        started = time.perf_counter_ns()
        for task in self._tasks.values():
            expected_input = digest(rows[task.start:task.end])
            if (
                task.context != context
                or task.input_digest != expected_input
                or task.task_id != _task_identity(context, task.start, task.end, expected_input)
                or type(task.epoch) is not int
                or task.epoch < 0
            ):
                raise Rejected("task identity or input is inconsistent with the manifest")
            self._reference[task.task_id] = reference_aggregate(rows[task.start:task.end])
            self.reference_rows += task.end - task.start
        self._reference_total = reference_aggregate(tuple(
            group for partial in self._reference.values() for group in partial
        ))
        self.validation_ns += time.perf_counter_ns() - started

    def reassign(self, task_id: str) -> Task:
        if task_id not in self._tasks or task_id in self._accepted:
            raise Rejected("only an unaccepted current task can be reassigned")
        task = replace(self._tasks[task_id], epoch=self._tasks[task_id].epoch + 1)
        self._tasks[task_id] = task
        return task

    def accept(self, result: Result) -> bool:
        started = time.perf_counter_ns()
        try:
            if any(type(value) is not int for value in (result.task.start, result.task.end, result.task.epoch)):
                raise Rejected("task range and epoch must be integers")
            expected = self._tasks.get(result.task.task_id)
            if expected is None or result.task != expected:
                raise Rejected("unknown task or stale context, range, skill, plan or ownership epoch")
            if type(result.row_count) is not int or result.row_count != expected.end - expected.start:
                raise Rejected("result row count mismatch")
            if result.input_digest != expected.input_digest:
                raise Rejected("result input identity mismatch")
            _validate_rows(result.groups)
            if result.output_digest != digest(result.groups):
                raise Rejected("result output identity mismatch")
            identity = _result_identity(result)
            previous = self._identities.get(expected.task_id)
            if previous is not None:
                if identity != previous:
                    raise Rejected("conflicting retry for an accepted task")
                return False
            if result.groups != self._reference[expected.task_id]:
                raise Rejected("independent range recomputation rejected the aggregate")
            self._accepted[expected.task_id] = result
            self._identities[expected.task_id] = identity
            return True
        finally:
            self.validation_ns += time.perf_counter_ns() - started

    def release(self) -> VerifiedRun:
        started = time.perf_counter_ns()
        try:
            validate_coverage(tuple(self._tasks.values()), len(self.rows))
            if self._accepted.keys() != self._tasks.keys():
                raise Rejected("release requires every planned range")
            totals: dict[int, int] = {}
            for task_id in self._tasks:
                for key, value in self._accepted[task_id].groups:
                    totals[key] = totals.get(key, 0) + value
            groups = tuple(sorted(totals.items()))
            if groups != self._reference_total:
                raise Rejected("merged aggregate differs from independently recomputed ranges")
            return VerifiedRun(
                self.context,
                len(self.rows),
                groups,
                tuple(self._tasks),
                tuple(self._identities[task_id] for task_id in self._tasks),
            )
        finally:
            self.validation_ns += time.perf_counter_ns() - started


class AdvisoryMemory:
    """Exact-context notes from typed verified outcomes, never commit authority.

VerifiedRun is an ordinary Python value, not an unforgeable authorization token.
The trusted coordinator and memory objects share a process in this experiment.
"""

    def __init__(self) -> None:
        self._notes: dict[Context, list[str]] = {}

    def remember(self, outcome: VerifiedRun, note: str) -> None:
        if not isinstance(outcome, VerifiedRun) or not isinstance(note, str):
            raise Rejected("memory requires a typed verified outcome and a textual note")
        self._notes.setdefault(outcome.context, []).append(note)

    def retrieve(self, context: Context) -> tuple[str, ...]:
        return tuple(self._notes.get(context, ()))
