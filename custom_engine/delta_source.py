"""Bounded local append-only Delta cuts; deliberately not a general Delta reader."""

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from custom_engine.engine import Event, _ARROW_SCHEMA, _DELTA_SCHEMA, _validate_event


class UnsupportedSource(ValueError):
    pass


def _hash(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _identity(value: object) -> str:
    return _hash(json.dumps(value, sort_keys=True, separators=(",", ":")).encode())


def _object(pairs: list) -> dict:
    result = {}
    for name, value in pairs:
        if name in result:
            raise UnsupportedSource("duplicate JSON field")
        result[name] = value
    return result


def _json(raw: bytes | str):
    def invalid(value):
        raise UnsupportedSource(f"non-finite JSON constant: {value}")

    try:
        return json.loads(raw, object_pairs_hook=_object, parse_constant=invalid)
    except (ValueError, UnicodeError) as error:
        raise UnsupportedSource("invalid source JSON") from error


@dataclass(frozen=True)
class DeltaCursor:
    table_id: str
    version: int
    cut_digest: str


@dataclass(frozen=True)
class FileCut:
    path: str
    version: int
    sha256: str
    size: int
    events: tuple[Event, ...]


@dataclass(frozen=True)
class DeltaSnapshot:
    table_id: str
    version: int
    log_hashes: tuple[str, ...]
    files: tuple[FileCut, ...]

    @property
    def cursor(self) -> DeltaCursor:
        identity = {"table_id": self.table_id, "version": self.version, "logs": self.log_hashes, "files": [{"path": item.path, "version": item.version, "sha256": item.sha256, "size": item.size} for item in self.files]}
        return DeltaCursor(self.table_id, self.version, _identity(identity))

    @property
    def events(self) -> tuple[Event, ...]:
        return tuple(event for item in self.files for event in item.events)

    def pairs(self) -> tuple[tuple[int, int], ...]:
        return tuple((event.key, event.value) for event in self.events)

    def prefix(self, version: int) -> "DeltaSnapshot":
        if type(version) is not int or not 0 <= version <= self.version:
            raise UnsupportedSource("invalid prefix version")
        return DeltaSnapshot(self.table_id, version, self.log_hashes[:version + 1], tuple(item for item in self.files if item.version <= version))


@dataclass(frozen=True)
class DeltaChanges:
    after: DeltaCursor
    snapshot: DeltaSnapshot
    files: tuple[FileCut, ...]

    @property
    def events(self) -> tuple[Event, ...]:
        return tuple(event for item in self.files for event in item.events)


class DeltaSource:
    """Read trusted local immutable files into a pinned, fully materialized cut."""

    def __init__(self, root: Path, *, max_versions: int = 128, max_files: int = 128, max_rows: int = 65536, max_bytes: int = 64 * 1024 * 1024, max_log_bytes: int = 1024 * 1024):
        for limit in (max_versions, max_files, max_rows, max_bytes, max_log_bytes):
            if type(limit) is not int or limit <= 0:
                raise UnsupportedSource("source limits must be positive integers")
        original = Path(root).absolute()
        if any(path.is_symlink() for path in (original, *original.parents)):
            raise UnsupportedSource("symlink table paths are not supported")
        self.root = original.resolve(strict=True)
        self.max_versions = max_versions
        self.max_files = max_files
        self.max_rows = max_rows
        self.max_bytes = max_bytes
        self.max_log_bytes = max_log_bytes

    def _read(self, relative: str, limit: int) -> bytes:
        parts = relative.split("/")
        if not relative or any(part in ("", ".", "..") for part in parts) or any(character in relative for character in ("%", ":", "\\", "\x00")):
            raise UnsupportedSource("only plain relative local paths are supported")
        path = self.root
        for part in parts:
            path = path / part
            if path.is_symlink():
                raise UnsupportedSource("symlink source files are not supported")
        try:
            if not path.is_file():
                raise UnsupportedSource("required source file is missing")
            with path.open("rb") as source:
                raw = source.read(limit + 1)
        except OSError as error:
            raise UnsupportedSource("source file could not be read") from error
        if len(raw) > limit:
            raise UnsupportedSource("encoded source byte limit exceeded")
        return raw

    def snapshot(self, version: int) -> DeltaSnapshot:
        if type(version) is not int or not 0 <= version < self.max_versions:
            raise UnsupportedSource("version must be an integer within the history cap")
        logs = []
        additions = []
        table_id = None
        protocol_seen = False
        metadata_seen = False
        total_bytes = 0
        paths = set()
        for current in range(version + 1):
            raw = self._read(f"_delta_log/{current:020d}.json", min(self.max_log_bytes, self.max_bytes - total_bytes))
            total_bytes += len(raw)
            if not raw.strip():
                raise UnsupportedSource("empty commit file")
            logs.append(_hash(raw))
            pending = []
            for line in raw.splitlines():
                action = _json(line)
                if type(action) is not dict or len(action) != 1:
                    raise UnsupportedSource("expected one action per JSON record")
                name, body = next(iter(action.items()))
                if type(body) is not dict:
                    raise UnsupportedSource("action body must be an object")
                if name == "protocol":
                    if current != 0 or protocol_seen or set(body) != {"minReaderVersion", "minWriterVersion"} or type(body["minReaderVersion"]) is not int or type(body["minWriterVersion"]) is not int or body != {"minReaderVersion": 1, "minWriterVersion": 2}:
                        raise UnsupportedSource("only one initial Reader 1 / Writer 2 protocol is supported")
                    protocol_seen = True
                elif name == "metaData":
                    if current != 0 or metadata_seen or set(body) - {"id", "format", "schemaString", "partitionColumns", "configuration", "createdTime", "name", "description"}:
                        raise UnsupportedSource("metadata changes or unknown metadata fields are unsupported")
                    if type(body.get("id")) is not str or not body["id"] or body.get("format") != {"provider": "parquet", "options": {}} or body.get("partitionColumns") != [] or body.get("configuration") != {} or type(body.get("schemaString")) is not str or _identity(_json(body["schemaString"])) != _identity(_DELTA_SCHEMA):
                        raise UnsupportedSource("unsupported metadata, configuration or schema")
                    metadata_seen = True
                    table_id = body["id"]
                elif name == "add":
                    pending.append(body)
                elif name not in ("commitInfo", "txn"):
                    raise UnsupportedSource(f"unsupported Delta action: {name}")
            if not protocol_seen or not metadata_seen:
                raise UnsupportedSource("initial protocol and metadata are required")
            for body in pending:
                nullable_features = {"deletionVector", "baseRowId", "defaultRowCommitVersion", "clusteringProvider"}
                if set(body) - {"path", "partitionValues", "size", "modificationTime", "dataChange", "stats", "tags"} - nullable_features or any(body.get(name) is not None for name in nullable_features):
                    raise UnsupportedSource("unsupported add fields/features")
                path = body.get("path")
                if type(path) is not str or not path.endswith(".parquet") or path.startswith("_delta_log/") or path in paths:
                    raise UnsupportedSource("invalid or duplicate data path")
                if body.get("partitionValues") != {} or body.get("dataChange") is not True or type(body.get("size")) is not int or body["size"] <= 0 or type(body.get("modificationTime")) is not int:
                    raise UnsupportedSource("only unpartitioned positive-size data-changing additions are supported")
                tags = body.get("tags")
                if tags is None:
                    tags = {}
                if type(tags) is not dict or any(type(key) is not str or type(value) is not str for key, value in tags.items()):
                    raise UnsupportedSource("invalid file tags")
                if len(additions) >= self.max_files:
                    raise UnsupportedSource("source file count limit exceeded")
                paths.add(path)
                additions.append((current, path, body["size"], tags.get("contentSha256")))
        files = []
        total_rows = 0
        for current, path, size, declared_hash in sorted(additions):
            if size > self.max_bytes - total_bytes:
                raise UnsupportedSource("encoded source byte limit exceeded")
            raw = self._read(path, size)
            total_bytes += len(raw)
            if len(raw) != size or declared_hash is not None and _hash(raw) != declared_hash:
                raise UnsupportedSource("file size or declared content digest changed")
            try:
                parquet = pq.ParquetFile(pa.BufferReader(raw))
                if not parquet.schema_arrow.equals(_ARROW_SCHEMA, check_metadata=False):
                    raise UnsupportedSource("physical Parquet schema is unsupported")
                total_rows += parquet.metadata.num_rows
                if total_rows > self.max_rows:
                    raise UnsupportedSource("source row limit exceeded")
                events = []
                for batch in parquet.iter_batches(batch_size=4096):
                    for row in batch.to_pylist():
                        event = Event(**row)
                        _validate_event(event)
                        events.append(event)
            except (pa.ArrowException, TypeError, ValueError) as error:
                raise UnsupportedSource("invalid or unsupported Parquet content") from error
            files.append(FileCut(path, current, _hash(raw), size, tuple(events)))
        for current, expected in enumerate(logs):
            if _hash(self._read(f"_delta_log/{current:020d}.json", self.max_log_bytes)) != expected:
                raise UnsupportedSource("log history changed during capture")
        return DeltaSnapshot(table_id, version, tuple(logs), tuple(files))

    def changes(self, after: DeltaCursor, until: int) -> DeltaChanges:
        if not isinstance(after, DeltaCursor) or type(after.version) is not int or type(until) is not int or not 0 <= after.version <= until:
            raise UnsupportedSource("invalid or backward source cursor")
        snapshot = self.snapshot(until)
        if snapshot.prefix(after.version).cursor != after:
            raise UnsupportedSource("cursor does not match retained table/source history")
        return DeltaChanges(after, snapshot, tuple(item for item in snapshot.files if item.version > after.version))
