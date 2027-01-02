from __future__ import annotations

import fcntl
import hashlib
import json
import os
import time
import uuid
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Callable, Iterator

import pyarrow as pa
import pyarrow.parquet as pq


@dataclass(frozen=True)
class Event:
    seq: int
    key: int
    value: int
    scheduled_ns: int
    payload: str = ""


_ARROW_SCHEMA = pa.schema(
    [
        pa.field("seq", pa.int64(), nullable=False),
        pa.field("key", pa.int64(), nullable=False),
        pa.field("value", pa.int64(), nullable=False),
        pa.field("scheduled_ns", pa.int64(), nullable=False),
        pa.field("payload", pa.string(), nullable=False),
    ]
)
_DELTA_SCHEMA = {
    "type": "struct",
    "fields": [
        {"name": field.name, "type": "string" if field.name == "payload" else "long", "nullable": False, "metadata": {}}
        for field in _ARROW_SCHEMA
    ],
}
_TOTAL_KEYS = ("bytes_written", "files_written", "fsync_count", "duration_ns")


def _json_bytes(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _digest(value: object) -> str:
    return hashlib.sha256(_json_bytes(value)).hexdigest()


def _validate_event(event: Event) -> None:
    if not isinstance(event, Event):
        raise TypeError("append accepts Event instances")
    for name in ("seq", "key", "value", "scheduled_ns"):
        value = getattr(event, name)
        if type(value) is not int or not -(1 << 63) <= value < (1 << 63):
            raise ValueError(f"{name} must be a signed 64-bit integer")
    if event.seq < 0 or event.scheduled_ns < 0:
        raise ValueError("sequence and scheduled time must be nonnegative")
    if not isinstance(event.payload, str):
        raise ValueError("payload must be a string")


class AmbiguousAppend(OSError):
    """The frame may be present. Resolve the prefix before retrying."""


class DurableEngine:
    """Single-writer local experiment with a resident WAL index and append-only Delta output."""

    def __init__(self, root: Path, fault_hook: Callable[[str], None] | None = None):
        started = time.perf_counter_ns()
        self.root = Path(root)
        self.table_path = self.root / "delta"
        self._log_path = self.table_path / "_delta_log"
        self._wal_path = self.root / "wal.jsonl"
        self._checkpoint_path = self.root / "checkpoint.json"
        self._fault_hook = fault_hook
        self._counters = {name: 0 for name in _TOTAL_KEYS}
        self._closed = False
        self._uncertain_append = False
        self._wal_fd: int | None = None
        self._lock_fd: int | None = None
        self._events: list[Event] = []
        self._state: dict[int, int] = {}
        self._processed_count = 0
        self._checkpointed_count = 0
        self._published_count = 0
        self._next_delta_version = 1
        self._next_batch_version = 0
        self._needs_reconcile = False
        self.root.mkdir(parents=True, exist_ok=True)
        try:
            self._lock_fd = os.open(self.root / "LOCK", os.O_RDWR | os.O_CREAT, 0o600)
            try:
                fcntl.flock(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise RuntimeError("engine directory already has a writer") from error
            metadata_path = self.root / "engine.json"
            is_new = not metadata_path.exists()
            if is_new:
                if self._wal_path.exists() or self.table_path.exists() or self._checkpoint_path.exists():
                    raise ValueError("unidentified engine artifacts; refusing to replace history")
                metadata = {"format_version": 2, "app_id": str(uuid.uuid4()), "table_id": str(uuid.uuid4()), "initialized": False}
                self._atomic_write(metadata_path, _json_bytes(metadata))
            else:
                metadata = json.loads(metadata_path.read_bytes())
            if set(metadata) != {"format_version", "app_id", "table_id", "initialized"} or metadata["format_version"] != 2:
                raise ValueError("unsupported engine metadata")
            if type(metadata["initialized"]) is not bool:
                raise ValueError("invalid engine initialization phase")
            if not all(isinstance(metadata[name], str) and metadata[name] for name in ("app_id", "table_id")):
                raise ValueError("invalid engine identity")
            self.app_id = metadata["app_id"]
            self._table_id = metadata["table_id"]
            initialized = metadata["initialized"]
            if initialized and not self._wal_path.exists():
                raise ValueError("WAL history is missing")
            if not initialized and (self._checkpoint_path.exists() or (self._wal_path.exists() and self._wal_path.stat().st_size)):
                raise ValueError("unfinished initialization contains unexpected data history")
            wal_flags = os.O_RDWR | os.O_APPEND
            create_wal = not self._wal_path.exists()
            if create_wal:
                self._fault("before_wal_creation")
                wal_flags |= os.O_CREAT | os.O_EXCL
            self._wal_fd = os.open(self._wal_path, wal_flags, 0o600)
            if create_wal:
                self._counters["files_written"] += 1
                self._sync(self._wal_fd)
                self._sync_directory(self.root)
            if not initialized:
                self._initialize_delta()
            elif not self._log_path.exists():
                raise ValueError("Delta log history is missing")
            self._load_wal()
            if self._events:
                # A previous writer may have failed between a complete write and sync.
                self._sync(self._wal_fd)
            self._reconcile_delta()
            if not initialized:
                metadata["initialized"] = True
                self._atomic_write(metadata_path, _json_bytes(metadata))
            self._restore_checkpoint()
            self._apply_until(len(self._events))
            self._sync_directory(self.root.parent)
            self.startup_duration_ns = time.perf_counter_ns() - started
            self._counters["duration_ns"] += self.startup_duration_ns
        except BaseException:
            self.close()
            raise

    @property
    def durable_count(self) -> int:
        return len(self._events)

    def matches_input(self, events: list[Event]) -> bool:
        """Compare the complete recovered WAL against a known publication decision."""
        self._check_open()
        return self._events == events

    @property
    def processed_count(self) -> int:
        return self._processed_count

    @property
    def checkpointed_count(self) -> int:
        return self._checkpointed_count

    @property
    def published_count(self) -> int:
        return self._published_count

    @property
    def pending_count(self) -> int:
        return self._processed_count - self._published_count

    @property
    def unprocessed_count(self) -> int:
        return len(self._events) - self._processed_count

    @property
    def oldest_pending_ns(self) -> int | None:
        if self._published_count == len(self._events):
            return None
        return self._events[self._published_count].scheduled_ns

    @property
    def state(self) -> dict[int, int]:
        return dict(self._state)

    @property
    def counters(self) -> dict[str, int]:
        return dict(self._counters)

    def append(self, events: list[Event]) -> dict:
        """Append new contiguous input; repeated producer sequences are rejected, not acknowledged again."""
        self._check_open()
        with self._measure() as metrics:
            for index, event in enumerate(events, start=len(self._events)):
                _validate_event(event)
                if event.seq != index:
                    raise ValueError(f"expected contiguous sequence {index}, received {event.seq}")
            if events:
                rows = [asdict(event) for event in events]
                frame = {"format_version": 1, "events": rows, "sha256": _digest(rows)}
                encoded = _json_bytes(frame) + b"\n"
                self._uncertain_append = True
                try:
                    self._write_all(self._wal_fd, encoded)
                    self._sync(self._wal_fd)
                    self._events.extend(events)
                    self._fault("after_wal_sync")
                except Exception as error:
                    raise AmbiguousAppend("WAL append outcome unknown, close and reopen before retry") from error
                self._uncertain_append = False
        return metrics

    def process(self, max_records: int) -> dict:
        self._check_open()
        if type(max_records) is not int or max_records < 0:
            raise ValueError("max_records must be a nonnegative integer")
        with self._measure() as metrics:
            self._apply_until(min(len(self._events), self._processed_count + max_records))
        return metrics

    def checkpoint(self) -> dict:
        self._check_open()
        with self._measure() as metrics:
            body = {
                "format_version": 1,
                "app_id": self.app_id,
                "processed_count": self._processed_count,
                "state": {str(key): value for key, value in self._state.items()},
            }
            snapshot = {"body": body, "sha256": _digest(body)}
            self._atomic_write(self._checkpoint_path, _json_bytes(snapshot), "after_checkpoint_file")
            self._checkpointed_count = self._processed_count
        return metrics

    def publish(self) -> dict:
        self._check_open()
        with self._measure() as metrics:
            metrics["published_events"] = []
            if self._needs_reconcile:
                self._reconcile_delta()
                self._needs_reconcile = False
            start = self._published_count
            end = self._processed_count
            if end > start:
                events = self._events[start:end]
                filename = f"part-{start:020d}-{end:020d}-{uuid.uuid4().hex}.snappy.parquet"
                parquet_path = self.table_path / filename
                table = pa.Table.from_pylist([asdict(event) for event in events], schema=_ARROW_SCHEMA)
                pq.write_table(table, parquet_path, compression="snappy", write_statistics=True)
                self._counters["bytes_written"] += parquet_path.stat().st_size
                self._counters["files_written"] += 1
                with parquet_path.open("rb") as parquet_file:
                    self._sync(parquet_file.fileno())
                self._sync_directory(self.table_path)
                self._fault("after_parquet")
                timestamp = time.time_ns() // 1_000_000
                source = {
                    "app_id": self.app_id,
                    "source_start": start,
                    "source_end": end,
                    "event_count": end - start,
                    "batch_version": self._next_batch_version,
                    "events_sha256": _digest([asdict(event) for event in events]),
                }
                actions = [
                    {"commitInfo": {"timestamp": timestamp, "operation": "WRITE", "operationParameters": {"mode": "Append", "partitionBy": "[]"}, "userMetadata": _json_bytes(source).decode("utf-8")}},
                    {"txn": {"appId": self.app_id, "version": self._next_batch_version, "lastUpdated": timestamp}},
                    {"add": {"path": filename, "partitionValues": {}, "size": parquet_path.stat().st_size, "modificationTime": timestamp, "dataChange": True, "stats": _json_bytes({"numRecords": len(events)}).decode("utf-8"), "tags": {"contentSha256": self._file_digest(parquet_path)}}},
                ]
                self._needs_reconcile = True
                self._exclusive_delta_commit(self._next_delta_version, actions)
                self._fault("after_delta_commit")
                self._published_count = end
                self._next_batch_version += 1
                self._next_delta_version += 1
                self._needs_reconcile = False
                metrics["published_events"] = events
        return metrics

    def close(self) -> None:
        if self._wal_fd is not None:
            os.close(self._wal_fd)
            self._wal_fd = None
        if self._lock_fd is not None:
            fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
            os.close(self._lock_fd)
            self._lock_fd = None
        self._closed = True

    def __enter__(self) -> DurableEngine:
        self._check_open()
        return self

    def __exit__(self, *arguments: object) -> None:
        self.close()

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("engine is closed")
        if self._uncertain_append:
            raise RuntimeError("WAL append outcome unknown, close and reopen to recover the prefix")

    def _fault(self, point: str) -> None:
        if self._fault_hook is not None:
            self._fault_hook(point)

    @contextmanager
    def _measure(self) -> Iterator[dict]:
        before = dict(self._counters)
        started = time.perf_counter_ns()
        metrics: dict = {}
        try:
            yield metrics
        finally:
            elapsed = time.perf_counter_ns() - started
            self._counters["duration_ns"] += elapsed
            metrics.update({name: self._counters[name] - before[name] for name in _TOTAL_KEYS})

    def _write_all(self, descriptor: int, data: bytes) -> None:
        remaining = memoryview(data)
        while remaining:
            written = os.write(descriptor, remaining)
            if written <= 0:
                raise OSError("write made no progress")
            self._counters["bytes_written"] += written
            remaining = remaining[written:]

    def _sync(self, descriptor: int) -> None:
        os.fsync(descriptor)
        self._counters["fsync_count"] += 1

    def _sync_directory(self, directory: Path) -> None:
        descriptor = os.open(directory, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            self._sync(descriptor)
        finally:
            os.close(descriptor)

    def _atomic_write(self, destination: Path, data: bytes, fault_point: str | None = None) -> None:
        temporary = destination.with_name(f".{destination.name}.{uuid.uuid4().hex}.tmp")
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        self._counters["files_written"] += 1
        try:
            self._write_all(descriptor, data)
            self._sync(descriptor)
        finally:
            os.close(descriptor)
        if fault_point:
            self._fault(fault_point)
        os.replace(temporary, destination)
        self._sync_directory(destination.parent)

    def _exclusive_delta_commit(self, version: int, actions: list[dict]) -> None:
        destination = self._log_path / f"{version:020d}.json"
        temporary = self._log_path / f".{version:020d}.{uuid.uuid4().hex}.tmp"
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        self._counters["files_written"] += 1
        try:
            self._write_all(descriptor, b"".join(_json_bytes(action) + b"\n" for action in actions))
            self._sync(descriptor)
        finally:
            os.close(descriptor)
        os.link(temporary, destination)
        self._sync_directory(self._log_path)
        temporary.unlink()
        self._sync_directory(self._log_path)

    def _initialize_delta(self) -> None:
        if self.table_path.exists() and any(self.table_path.glob("*.parquet")):
            raise ValueError("unfinished initialization contains unexpected output data")
        self._log_path.mkdir(parents=True, exist_ok=True)
        self._sync_directory(self.table_path)
        self._sync_directory(self.root)
        existing_versions = list(self._log_path.glob("*.json"))
        if existing_versions:
            if [entry.name for entry in existing_versions] != ["00000000000000000000.json"]:
                raise ValueError("unfinished initialization contains unexpected Delta history")
            return
        timestamp = time.time_ns() // 1_000_000
        self._fault("before_delta_zero_commit")
        self._exclusive_delta_commit(
            0,
            [
                {"commitInfo": {"timestamp": timestamp, "operation": "CREATE TABLE"}},
                {"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}},
                {"metaData": {"id": self._table_id, "format": {"provider": "parquet", "options": {}}, "schemaString": _json_bytes(_DELTA_SCHEMA).decode("utf-8"), "partitionColumns": [], "configuration": {}, "createdTime": timestamp}},
            ],
        )
        self._fault("after_delta_zero_commit")

    def _load_wal(self) -> None:
        raw = self._wal_path.read_bytes()
        valid_length = 0
        for line in raw.splitlines(keepends=True):
            if not line.endswith(b"\n"):
                os.ftruncate(self._wal_fd, valid_length)
                self._sync(self._wal_fd)
                break
            try:
                frame = json.loads(line)
                if set(frame) != {"format_version", "events", "sha256"} or frame["format_version"] != 1:
                    raise ValueError("unsupported WAL frame")
                rows = frame["events"]
                if not isinstance(rows, list) or not rows or frame["sha256"] != _digest(rows):
                    raise ValueError("WAL checksum or frame is invalid")
                for row in rows:
                    event = Event(**row)
                    _validate_event(event)
                    if event.seq != len(self._events):
                        raise ValueError("WAL contains a sequence gap or duplicate")
                    self._events.append(event)
            except (TypeError, KeyError, json.JSONDecodeError) as error:
                raise ValueError("corrupt WAL frame") from error
            valid_length += len(line)

    def _restore_checkpoint(self) -> None:
        if not self._checkpoint_path.exists():
            return
        try:
            snapshot = json.loads(self._checkpoint_path.read_bytes())
            body = snapshot["body"]
            if snapshot["sha256"] != _digest(body):
                raise ValueError("checkpoint checksum mismatch")
            if set(body) != {"format_version", "app_id", "processed_count", "state"}:
                raise ValueError("unsupported checkpoint fields")
            if body["format_version"] != 1 or body["app_id"] != self.app_id:
                raise ValueError("checkpoint identity mismatch")
            count = body["processed_count"]
            if type(count) is not int or not 0 <= count <= len(self._events):
                raise ValueError("checkpoint refers to missing WAL history")
            state = body["state"]
            if not isinstance(state, dict) or any(type(value) is not int for value in state.values()):
                raise ValueError("invalid checkpoint state")
            self._state = {int(key): value for key, value in state.items()}
            self._processed_count = count
            self._checkpointed_count = count
        except (TypeError, KeyError, json.JSONDecodeError) as error:
            raise ValueError("corrupt checkpoint") from error

    def _apply_until(self, end: int) -> None:
        for event in self._events[self._processed_count:end]:
            self._state[event.key] = self._state.get(event.key, 0) + event.value
        self._processed_count = end

    def _reconcile_delta(self) -> None:
        entries = list(self._log_path.iterdir())
        if any("checkpoint" in entry.name for entry in entries):
            raise ValueError("unsupported Delta checkpoint feature")
        versions = sorted(entry for entry in entries if len(entry.name) == 25 and entry.name[:20].isdigit() and entry.suffix == ".json")
        if not versions or [int(entry.stem) for entry in versions] != list(range(len(versions))):
            raise ValueError("Delta log history has gaps or is missing")
        published = 0
        batch_version = 0
        for version, entry in enumerate(versions):
            try:
                actions = [json.loads(line) for line in entry.read_bytes().splitlines()]
                if any(not isinstance(action, dict) or len(action) != 1 for action in actions):
                    raise ValueError("invalid Delta action")
                if version == 0:
                    protocol = [action["protocol"] for action in actions if "protocol" in action]
                    metadata = [action["metaData"] for action in actions if "metaData" in action]
                    if protocol != [{"minReaderVersion": 1, "minWriterVersion": 2}] or len(metadata) != 1:
                        raise ValueError("unsupported Delta protocol or table features")
                    definition = metadata[0]
                    if definition["id"] != self._table_id or json.loads(definition["schemaString"]) != _DELTA_SCHEMA:
                        raise ValueError("Delta table identity or schema changed")
                    if definition["partitionColumns"] or definition["configuration"] or definition["format"] != {"provider": "parquet", "options": {}}:
                        raise ValueError("unsupported Delta table configuration")
                    if any(next(iter(action)) not in {"protocol", "metaData", "commitInfo"} for action in actions):
                        raise ValueError("unsupported Delta initialization action")
                    continue
                if sorted(next(iter(action)) for action in actions) != ["add", "commitInfo", "txn"]:
                    raise ValueError("unsupported external Delta mutation or action")
                combined = {name: value for action in actions for name, value in action.items()}
                transaction = combined["txn"]
                source = json.loads(combined["commitInfo"]["userMetadata"])
                end = source["source_end"]
                if transaction["appId"] != self.app_id or type(transaction["version"]) is not int or transaction["version"] != batch_version:
                    raise ValueError("Delta transaction identity or version mismatch")
                if source["app_id"] != self.app_id or source["batch_version"] != batch_version or source["source_start"] != published:
                    raise ValueError("Delta source ranges overlap or have a gap")
                if type(end) is not int or not published < end <= len(self._events) or source["event_count"] != end - published:
                    raise ValueError("Delta commit refers to missing WAL history")
                if source["events_sha256"] != _digest([asdict(event) for event in self._events[published:end]]):
                    raise ValueError("Delta source data does not match WAL")
                addition = combined["add"]
                relative = Path(addition["path"])
                if relative.is_absolute() or len(relative.parts) != 1 or relative.name in {".", ".."}:
                    raise ValueError("unsupported Delta data path")
                if addition["partitionValues"] or addition["dataChange"] is not True:
                    raise ValueError("unsupported Delta add action")
                data_path = self.table_path / relative
                if not data_path.is_file() or data_path.stat().st_size != addition["size"]:
                    raise ValueError("committed Delta data file is missing or truncated")
                if addition["tags"]["contentSha256"] != self._file_digest(data_path):
                    raise ValueError("committed Delta data checksum mismatch")
                published = end
                batch_version += 1
            except (TypeError, KeyError, json.JSONDecodeError) as error:
                raise ValueError(f"corrupt Delta log version {version}") from error
        self._published_count = published
        self._next_batch_version = batch_version
        self._next_delta_version = len(versions)

    @staticmethod
    def _file_digest(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as source:
            while chunk := source.read(1024 * 1024):
                digest.update(chunk)
        return digest.hexdigest()
