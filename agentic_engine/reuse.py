"""Trusted-local sum DAG reuse with bounded logical artifact retention.

Construct immutable plans with the factories. Digests identify local contents;
they are neither authority nor semantic proofs. There is no persistence, MCP,
LLM execution, concurrency, arbitrary UDF support, or byte/RSS memory bound.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
from itertools import groupby
import json


Rows = tuple[tuple[int, int], ...]
STRATEGIES = ("recompute", "whole-cut", "dependency-trace", "frontier")


class ReuseRejected(ValueError):
    pass


def _digest(value: object) -> str:
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def _text(value: str, name: str) -> None:
    if type(value) is not str or not value:
        raise ReuseRejected(f"{name} must be a nonempty string")


def _integer(value: int, name: str, minimum: int | None = None) -> None:
    if type(value) is not int or (minimum is not None and value < minimum):
        raise ReuseRejected(f"{name} must be an integer" + (f" >= {minimum}" if minimum is not None else ""))


def _rows(rows: Rows) -> None:
    if type(rows) is not tuple or any(
        type(row) is not tuple or len(row) != 2 or any(type(value) is not int for value in row)
        for row in rows
    ):
        raise ReuseRejected("rows must be immutable integer key/value pairs")


@dataclass(frozen=True)
class Segment:
    segment_id: str
    rows: Rows
    content_digest: str = field(init=False)

    def __post_init__(self) -> None:
        _text(self.segment_id, "segment identity")
        _rows(self.rows)
        object.__setattr__(self, "content_digest", _digest(self.rows))


@dataclass(frozen=True, order=True)
class SourceRange:
    segment_id: str
    content_digest: str
    start: int
    end: int

    def __post_init__(self) -> None:
        _text(self.segment_id, "segment identity")
        _text(self.content_digest, "content digest")
        _integer(self.start, "range start", 0)
        _integer(self.end, "range end", self.start)


def _coverage(ranges: tuple[SourceRange, ...]) -> tuple[SourceRange, ...]:
    if type(ranges) is not tuple or any(type(source) is not SourceRange for source in ranges):
        raise ReuseRejected("coverage must be an immutable tuple of source ranges")
    canonical: list[SourceRange] = []
    versions: dict[str, str] = {}
    for source in sorted(ranges):
        if source.start == source.end:
            continue
        previous_version = versions.setdefault(source.segment_id, source.content_digest)
        if previous_version != source.content_digest:
            raise ReuseRejected("one cut cannot mix content versions of a logical segment")
        if canonical:
            previous = canonical[-1]
            same_source = (source.segment_id, source.content_digest) == (previous.segment_id, previous.content_digest)
            if same_source and source.start < previous.end:
                raise ReuseRejected("source coverage overlaps")
            if same_source and source.start == previous.end:
                canonical[-1] = SourceRange(source.segment_id, source.content_digest, previous.start, source.end)
                continue
        canonical.append(source)
    return tuple(canonical)


@dataclass(frozen=True)
class Node:
    kind: str
    operator: str
    skill: str
    schema: str
    version: int
    state_predecessor: str
    segment: Segment | None = None
    start: int = 0
    end: int = 0
    multiplier: int = 1
    children: tuple[Node, ...] = ()
    node_id: str = field(init=False)
    coverage: tuple[SourceRange, ...] = field(init=False)

    def __post_init__(self) -> None:
        for name in ("kind", "operator", "skill", "schema", "state_predecessor"):
            _text(getattr(self, name), name)
        _integer(self.version, "version", 1)
        _integer(self.multiplier, "multiplier")
        _integer(self.start, "range start", 0)
        _integer(self.end, "range end", self.start)
        if type(self.children) is not tuple or any(type(child) is not Node for child in self.children):
            raise ReuseRejected("children must be an immutable tuple of nodes")
        identity: dict[str, object] = {
            "kind": self.kind,
            "operator": self.operator,
            "skill": self.skill,
            "schema": self.schema,
            "version": self.version,
            "state_predecessor": self.state_predecessor,
        }
        if self.kind == "leaf":
            if self.operator != "scale" or type(self.segment) is not Segment or self.children:
                raise ReuseRejected("leaf nodes implement scale over one immutable segment range")
            if self.end > len(self.segment.rows):
                raise ReuseRejected("source range exceeds segment length")
            source = SourceRange(self.segment.segment_id, self.segment.content_digest, self.start, self.end)
            coverage = _coverage((source,))
            identity.update({
                "segment_id": self.segment.segment_id,
                "content_digest": self.segment.content_digest,
                "start": self.start,
                "end": self.end,
                "multiplier": self.multiplier,
            })
        elif self.kind == "merge":
            if self.operator != "sum" or self.segment is not None or not self.children:
                raise ReuseRejected("merge nodes implement sum over child artifacts")
            if self.start != 0 or self.end != 0 or self.multiplier != 1:
                raise ReuseRejected("merge nodes cannot contain leaf parameters")
            ordered = tuple(sorted(self.children, key=lambda child: child.node_id))
            object.__setattr__(self, "children", ordered)
            coverage = _coverage(tuple(source for child in ordered for source in child.coverage))
            identity["children"] = tuple(child.node_id for child in ordered)
        else:
            raise ReuseRejected("unsupported node kind")
        object.__setattr__(self, "coverage", coverage)
        object.__setattr__(self, "node_id", _digest(identity))


@dataclass(frozen=True)
class Plan:
    root: Node
    expected_cut: tuple[SourceRange, ...]
    plan_id: str = field(init=False)
    nodes: tuple[Node, ...] = field(init=False)
    coverage: tuple[SourceRange, ...] = field(init=False)

    def __post_init__(self) -> None:
        if type(self.root) is not Node:
            raise ReuseRejected("plan root must be a node")
        expected = _coverage(self.expected_cut)
        if self.root.coverage != expected:
            raise ReuseRejected("root coverage does not exactly match expected source cut")
        seen: set[str] = set()
        ordered: list[Node] = []

        def visit(node: Node) -> None:
            if node.node_id in seen:
                return
            seen.add(node.node_id)
            for child in node.children:
                visit(child)
            ordered.append(node)

        visit(self.root)
        identity = (self.root.node_id, tuple((source.segment_id, source.content_digest, source.start, source.end) for source in expected))
        object.__setattr__(self, "expected_cut", expected)
        object.__setattr__(self, "coverage", expected)
        object.__setattr__(self, "nodes", tuple(ordered))
        object.__setattr__(self, "plan_id", _digest(identity))


def make_segment(segment_id: str, rows: Rows) -> Segment:
    return Segment(segment_id, rows)


def source_range(segment: Segment, start: int = 0, end: int | None = None) -> SourceRange:
    if type(segment) is not Segment:
        raise ReuseRejected("source must be an immutable segment")
    selected_end = len(segment.rows) if end is None else end
    selected = SourceRange(segment.segment_id, segment.content_digest, start, selected_end)
    if selected.end > len(segment.rows):
        raise ReuseRejected("source range exceeds segment length")
    return selected


def leaf(
    segment: Segment,
    start: int = 0,
    end: int | None = None,
    *,
    multiplier: int = 1,
    operator: str = "scale",
    skill: str = "dict-scale-v1",
    schema: str = "integer-pairs-v1",
    version: int = 1,
    state_predecessor: str = "stateless",
) -> Node:
    if type(segment) is not Segment:
        raise ReuseRejected("source must be an immutable segment")
    return Node("leaf", operator, skill, schema, version, state_predecessor, segment, start, len(segment.rows) if end is None else end, multiplier)


def merge(
    children: tuple[Node, ...],
    *,
    operator: str = "sum",
    skill: str = "dict-merge-v1",
    schema: str = "integer-pairs-v1",
    version: int = 1,
    state_predecessor: str = "stateless",
) -> Node:
    return Node("merge", operator, skill, schema, version, state_predecessor, children=children)


def make_plan(root: Node, expected_cut: tuple[SourceRange, ...]) -> Plan:
    return Plan(root, expected_cut)


def _worker(rows: Rows) -> Rows:
    totals: dict[int, int] = {}
    for key, value in rows:
        totals[key] = totals.get(key, 0) + value
    return tuple(sorted(totals.items()))


def _reference(rows: Rows) -> Rows:
    ordered = sorted(rows, key=lambda pair: pair[0])
    return tuple((key, sum(value for _, value in group)) for key, group in groupby(ordered, key=lambda pair: pair[0]))


def _input_rows(node: Node, artifacts: dict[str, Rows]) -> Rows:
    if node.kind == "leaf":
        if node.segment is None:
            raise ReuseRejected("leaf has no source")
        return tuple((key, value * node.multiplier) for key, value in node.segment.rows[node.start:node.end])
    return tuple(pair for child in node.children for pair in artifacts[child.node_id])


@dataclass(frozen=True)
class Activation:
    activation_id: str
    plan_id: str
    groups: Rows
    reused_nodes: int
    computed_nodes: int
    request_id: int
    epoch: int
    expected_predecessor: str | None


class Ledger:
    """Single-process coordinator; callers explicitly retain older generations.

    The budget counts unique logical artifacts at the old/new handoff peak.
    Cached immutable artifacts are trusted; newly computed ones are independently
    recomputed by sort/group. Metadata visit counts cover liveness maintenance
    only, not common plan preparation or Python set/dictionary bookkeeping.
    """

    def __init__(self, strategy: str, max_live_artifacts: int, epoch: int = 1) -> None:
        if type(strategy) is not str or strategy not in STRATEGIES:
            raise ReuseRejected("unsupported reuse strategy")
        _integer(max_live_artifacts, "artifact budget", 1)
        _integer(epoch, "epoch", 1)
        self.strategy = strategy
        self.max_live_artifacts = max_live_artifacts
        self.epoch = epoch
        self._high_watermark = 0
        self._active_id: str | None = None
        self._pins: dict[str, str] = {}
        self._artifacts: dict[str, Rows] = {}
        self._nodes: dict[str, Node] = {}
        self._plans: dict[str, Plan] = {}
        self._activations: dict[str, Activation] = {}
        self._requests: dict[int, str] = {}
        self._references: dict[str, int] = {}
        self._counters = {
            "activations": 0,
            "leaf_rows_computed": 0,
            "leaf_rows_verified": 0,
            "nodes_computed": 0,
            "nodes_verified": 0,
            "nodes_reused": 0,
            "metadata_node_visits": 0,
            "artifacts_collected": 0,
            "peak_live_artifacts": 0,
        }

    @property
    def active_id(self) -> str | None:
        return self._active_id

    @property
    def active_plan_id(self) -> str | None:
        return None if self._active_id is None else self._activations[self._active_id].plan_id

    @property
    def stats(self) -> dict[str, int]:
        return {
            **self._counters,
            "retained_artifacts": len(self._artifacts),
            "retained_activations": len(self._activations),
            "retained_requests": len(self._requests),
            "retained_nodes": len(self._nodes),
            "protected_generations": len(set(self._pins.values())),
            "root_pins": len(self._pins),
        }

    def _root(self, activation_id: str) -> str:
        return self._plans[self._activations[activation_id].plan_id].root.node_id

    def _add_reference(self, node_id: str) -> None:
        self._counters["metadata_node_visits"] += 1
        previous = self._references.get(node_id, 0)
        self._references[node_id] = previous + 1
        if previous == 0:
            for child in self._nodes[node_id].children:
                self._add_reference(child.node_id)

    def _drop_reference(self, node_id: str) -> None:
        self._counters["metadata_node_visits"] += 1
        previous = self._references[node_id]
        if previous > 1:
            self._references[node_id] = previous - 1
            return
        node = self._nodes.pop(node_id)
        del self._references[node_id]
        del self._artifacts[node_id]
        self._counters["artifacts_collected"] += 1
        for child in node.children:
            self._drop_reference(child.node_id)

    def _clean_receipts(self) -> None:
        protected = set(self._pins.values())
        self._activations = {identity: receipt for identity, receipt in self._activations.items() if identity in protected}
        retained_plans = {receipt.plan_id for receipt in self._activations.values()}
        self._plans = {identity: plan for identity, plan in self._plans.items() if identity in retained_plans}
        self._requests = {request_id: identity for request_id, identity in self._requests.items() if identity in protected}

    def _trace_collect(self) -> None:
        reachable: set[str] = set()

        def visit(node_id: str) -> None:
            if node_id in reachable:
                return
            reachable.add(node_id)
            self._counters["metadata_node_visits"] += 1
            for child in self._nodes[node_id].children:
                visit(child.node_id)

        for identity in set(self._pins.values()):
            visit(self._root(identity))
        unreachable = set(self._artifacts) - reachable
        for node_id in unreachable:
            del self._artifacts[node_id]
            del self._nodes[node_id]
        self._counters["artifacts_collected"] += len(unreachable)

    def collect(self) -> None:
        if self.strategy != "frontier":
            self._trace_collect()
        self._clean_receipts()

    def activate(
        self,
        plan: Plan,
        expected_predecessor: str | None,
        epoch: int,
        request_id: int,
    ) -> Activation:
        if type(plan) is not Plan:
            raise ReuseRejected("activation requires an immutable plan")
        _integer(epoch, "epoch", 1)
        _integer(request_id, "request identity", 1)
        if expected_predecessor is not None:
            _text(expected_predecessor, "expected predecessor")
        if epoch != self.epoch:
            raise ReuseRejected("stale ownership epoch")
        if request_id in self._requests:
            receipt = self._activations[self._requests[request_id]]
            if (receipt.plan_id, receipt.epoch, receipt.expected_predecessor) != (plan.plan_id, epoch, expected_predecessor):
                raise ReuseRejected("request identity conflicts with a retained activation")
            return receipt
        if request_id <= self._high_watermark:
            raise ReuseRejected("request identity has expired or is not increasing")
        if expected_predecessor != self._active_id:
            raise ReuseRejected("active predecessor generation changed")
        candidate_ids = {node.node_id for node in plan.nodes}
        peak = len(set(self._artifacts) | candidate_ids)
        if peak > self.max_live_artifacts:
            raise ReuseRejected("artifact budget would be exceeded at activation handoff")
        whole_hit = self.strategy == "whole-cut" and plan.root.node_id in self._artifacts
        reuse_nodes = self.strategy in ("dependency-trace", "frontier") or whole_hit
        working: dict[str, Rows] = {}
        staged: dict[str, Rows] = {}
        leaf_rows = 0
        reused = 0
        for node in plan.nodes:
            if reuse_nodes and node.node_id in self._artifacts:
                working[node.node_id] = self._artifacts[node.node_id]
                reused += 1
                continue
            inputs = _input_rows(node, working)
            groups = _worker(inputs)
            _rows(groups)
            if groups != _reference(inputs):
                raise ReuseRejected("independent artifact verification failed")
            if node.node_id in self._artifacts and self._artifacts[node.node_id] != groups:
                raise ReuseRejected("same content identity produced conflicting contents")
            staged[node.node_id] = groups
            working[node.node_id] = groups
            if node.kind == "leaf":
                leaf_rows += node.end - node.start
        computed = len(staged)
        activation_id = f"activation:{epoch}:{request_id}"
        receipt = Activation(activation_id, plan.plan_id, working[plan.root.node_id], reused, computed, request_id, epoch, expected_predecessor)
        old_active = self._active_id
        old_root = None if old_active is None else self._root(old_active)
        self._artifacts.update(staged)
        self._nodes.update((node.node_id, node) for node in plan.nodes)
        self._plans[plan.plan_id] = plan
        self._activations[activation_id] = receipt
        self._requests[request_id] = activation_id
        self._pins["active"] = activation_id
        self._active_id = activation_id
        self._high_watermark = request_id
        self._counters["activations"] += 1
        self._counters["leaf_rows_computed"] += leaf_rows
        self._counters["leaf_rows_verified"] += leaf_rows
        self._counters["nodes_computed"] += computed
        self._counters["nodes_verified"] += computed
        self._counters["nodes_reused"] += reused
        self._counters["peak_live_artifacts"] = max(self._counters["peak_live_artifacts"], peak)
        if self.strategy == "frontier":
            self._add_reference(plan.root.node_id)
            if old_root is not None:
                self._drop_reference(old_root)
        self.collect()
        return receipt

    def pin(self, pin_id: str, activation_id: str) -> None:
        _text(pin_id, "pin identity")
        _text(activation_id, "activation identity")
        if pin_id == "active":
            raise ReuseRejected("the active pin is managed by activation")
        if activation_id not in self._activations:
            raise ReuseRejected("activation is no longer retained")
        if pin_id in self._pins:
            if self._pins[pin_id] != activation_id:
                raise ReuseRejected("pin identity already protects another generation")
            return
        self._pins[pin_id] = activation_id
        if self.strategy == "frontier":
            self._add_reference(self._root(activation_id))

    def read_pin(self, pin_id: str) -> Activation:
        _text(pin_id, "pin identity")
        if pin_id not in self._pins:
            raise ReuseRejected("unknown pin")
        return self._activations[self._pins[pin_id]]

    def unpin(self, pin_id: str) -> None:
        _text(pin_id, "pin identity")
        if pin_id == "active":
            raise ReuseRejected("the active pin is managed by activation")
        if pin_id not in self._pins:
            raise ReuseRejected("unknown pin")
        identity = self._pins.pop(pin_id)
        if self.strategy == "frontier":
            self._drop_reference(self._root(identity))
        self.collect()

    def fence(self, new_epoch: int) -> None:
        _integer(new_epoch, "epoch", 1)
        if new_epoch <= self.epoch:
            raise ReuseRejected("ownership epoch must increase")
        self.epoch = new_epoch

    def snapshot(self) -> tuple[object, ...]:
        return (
            self.strategy,
            self.max_live_artifacts,
            self.epoch,
            self._high_watermark,
            self._active_id,
            tuple(sorted(self._pins.items())),
            tuple(sorted(self._artifacts.items())),
            tuple(sorted((identity, tuple(child.node_id for child in node.children)) for identity, node in self._nodes.items())),
            tuple(sorted((identity, plan.root.node_id) for identity, plan in self._plans.items())),
            tuple(sorted(self._activations.items())),
            tuple(sorted(self._requests.items())),
            tuple(sorted(self._references.items())),
            tuple(sorted(self.stats.items())),
        )
