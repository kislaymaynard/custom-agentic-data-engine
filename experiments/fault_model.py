"""Bounded publication/recovery model with idealized atomic durable transitions.

This is an executable specification, not a consensus proof or a filesystem test.
The model uses ordered projection inputs, one output table and one active stage.
Checkpoints conservatively cover only completed output. Durable media, remote
object writes and metadata transactions are atomic and survive modeled crashes.
"""

from __future__ import annotations

import argparse
from collections import Counter, deque
from dataclasses import asdict, dataclass, replace
import json
from typing import Iterator


PROTOCOLS = (
    "correct",
    "new-transaction-after-ambiguous-commit",
    "staged-is-committed",
    "missing-fencing",
)


@dataclass(frozen=True)
class Config:
    events: int = 2
    faults: int = 1
    protocol: str = "correct"
    max_states: int = 500_000

    def __post_init__(self) -> None:
        if not 1 <= self.events <= 5:
            raise ValueError("events must be between 1 and 5")
        if not 0 <= self.faults <= 3:
            raise ValueError("faults must be between 0 and 3")
        if self.protocol not in PROTOCOLS:
            raise ValueError("unknown protocol")
        if self.max_states < 1:
            raise ValueError("max_states must be positive")


@dataclass(frozen=True)
class Transaction:
    version: int
    start: int
    end: int
    rows: tuple[int, ...]


@dataclass(frozen=True)
class State:
    durable_count: int = 0
    wal: tuple[int, ...] = ()
    pending_input: int | None = None
    acknowledged: tuple[int, ...] = ()
    processed: int = 0
    total: int = 0
    checkpoint_offset: int = 0
    checkpoint_total: int = 0
    output_buffer: tuple[int, ...] = ()
    stage: Transaction | None = None
    delta_rows: tuple[int, ...] = ()
    delta_transactions: tuple[Transaction, ...] = ()
    completed_offset: int = 0
    gc_floor: int = 0
    epoch: int = 0
    failures: int = 0
    online: bool = True
    obsolete_writes: tuple[tuple[int, int, str], ...] = ()


def committed_transaction(state: State, stage: Transaction) -> bool:
    return stage in state.delta_transactions


def transitions(state: State, config: Config) -> Iterator[tuple[str, State]]:
    if not state.online:
        stage = state.stage
        if (
            config.protocol == "new-transaction-after-ambiguous-commit"
            and stage is not None
            and committed_transaction(state, stage)
        ):
            stage = replace(stage, version=stage.version + config.events + 1)
        yield "recover", replace(
            state,
            online=True,
            epoch=state.epoch + 1,
            processed=state.checkpoint_offset,
            total=state.checkpoint_total,
            stage=stage,
        )
        return

    if state.pending_input is None and state.durable_count < config.events:
        event = state.durable_count + 1
        yield f"accept:{event}", replace(state, pending_input=event)
    if state.pending_input is not None:
        event = state.pending_input
        yield f"persist:{event}", replace(
            state,
            durable_count=event,
            wal=state.wal + (event,),
            pending_input=None,
        )
    for event in range(1, state.durable_count + 1):
        if event not in state.acknowledged:
            yield f"ack:{event}", replace(
                state,
                acknowledged=tuple(sorted(state.acknowledged + (event,))),
            )
    event = state.processed + 1
    if event in state.wal:
        output_buffer = state.output_buffer
        if event > state.completed_offset:
            output_buffer += (event,)
        yield f"process:{event}", replace(
            state,
            processed=event,
            total=state.total + event,
            output_buffer=output_buffer,
        )
    if state.stage is None and state.output_buffer:
        for length in range(1, len(state.output_buffer) + 1):
            rows = state.output_buffer[:length]
            stage = Transaction(rows[-1], rows[0], rows[-1], rows)
            yield f"stage:{stage.start}-{stage.end}", replace(state, stage=stage)
    if state.stage is not None:
        stage = state.stage
        maximum_version = max(
            (transaction.version for transaction in state.delta_transactions),
            default=0,
        )
        if stage.version > maximum_version:
            yield f"delta_commit:{stage.version}", replace(
                state,
                delta_rows=state.delta_rows + stage.rows,
                delta_transactions=state.delta_transactions + (stage,),
            )
        else:
            yield f"delta_retry_noop:{stage.version}", state
        if committed_transaction(state, stage) or config.protocol == "staged-is-committed":
            yield f"complete:{stage.start}-{stage.end}", replace(
                state,
                completed_offset=stage.end,
                stage=None,
                output_buffer=tuple(
                    event for event in state.output_buffer if event > stage.end
                ),
            )
    if state.checkpoint_offset < state.processed <= state.completed_offset:
        yield f"checkpoint:{state.processed}", replace(
            state,
            checkpoint_offset=state.processed,
            checkpoint_total=state.total,
        )
    safe_floor = min(state.checkpoint_offset, state.completed_offset)
    for floor in range(state.gc_floor + 1, safe_floor + 1):
        yield f"gc:{floor}", replace(
            state,
            gc_floor=floor,
            wal=tuple(event for event in state.wal if event > floor),
        )
    for request_epoch in range(state.epoch):
        for boundary in ("append", "publication"):
            if config.protocol == "missing-fencing":
                yield f"stale_accepted:{request_epoch}:{boundary}", replace(
                    state,
                    obsolete_writes=state.obsolete_writes
                    + ((request_epoch, state.epoch, boundary),),
                )
            else:
                yield f"stale_rejected:{request_epoch}:{boundary}", state
    if state.failures < config.faults:
        yield "crash", replace(
            state,
            online=False,
            failures=state.failures + 1,
            pending_input=None,
            processed=0,
            total=0,
            output_buffer=(),
        )


def invariant_error(state: State, config: Config) -> str | None:
    if state.obsolete_writes:
        return "obsolete owner write accepted"
    counts = Counter(state.delta_rows)
    if any(count > 1 for count in counts.values()):
        return "duplicate published row"
    if any(event < 1 or event > config.events for event in state.delta_rows):
        return "published row outside the input domain"
    if any(counts[event] != 1 for event in range(1, state.completed_offset + 1)):
        return "coordinator completed output that Delta has not committed"
    if state.checkpoint_offset > state.completed_offset:
        return "checkpoint exceeds safely completed output"
    if state.gc_floor > min(state.checkpoint_offset, state.completed_offset):
        return "garbage collection removed a recovery reference"
    if state.wal != tuple(range(state.gc_floor + 1, state.durable_count + 1)):
        return "durable input history has a gap"
    if any(event > state.durable_count for event in state.acknowledged):
        return "acknowledged input was not durable"
    for event in state.acknowledged:
        if event not in state.wal and event > state.checkpoint_offset and counts[event] == 0:
            return "acknowledged input has no recovery representation"
    if state.checkpoint_total != sum(range(1, state.checkpoint_offset + 1)):
        return "checkpoint state diverges from reference execution"
    if state.online and state.total != sum(range(1, state.processed + 1)):
        return "replayed operator state diverges from reference execution"
    if state.stage is not None:
        if state.stage.rows != tuple(range(state.stage.start, state.stage.end + 1)):
            return "staged source interval does not match its payload"
        if state.stage.start != state.completed_offset + 1:
            return "staged output overlaps or skips completed progress"
        for transaction in state.delta_transactions:
            if transaction.version == state.stage.version and transaction != state.stage:
                return "transaction identity reused with different contents"
    return None


def drained_error(state: State, config: Config) -> str | None:
    expected = tuple(range(1, config.events + 1))
    if not state.online or state.durable_count != config.events:
        return "healthy drain did not durably ingest all scheduled inputs"
    if state.acknowledged != expected:
        return "healthy drain did not acknowledge all durable inputs"
    if state.delta_rows != expected:
        return "healthy drain lost or duplicated acknowledged output"
    if state.processed != config.events or state.completed_offset != config.events:
        return "healthy drain did not finish processing and publication"
    if state.stage is not None or state.output_buffer:
        return "healthy drain left outstanding output"
    return invariant_error(state, config)


def healthy_drain(state: State, config: Config) -> tuple[State, list[str], str | None]:
    actions: list[str] = []
    limit = 30 * (config.events + config.faults + 1)
    for _ in range(limit):
        error = invariant_error(state, config)
        if error is not None:
            return state, actions, error
        choices = [
            (action, successor)
            for action, successor in transitions(state, config)
            if action != "crash" and not action.startswith("stale_") and successor != state
        ]
        if not choices:
            return state, actions, drained_error(state, config)
        action, state = choices[0]
        actions.append(action)
    return state, actions, "healthy drain exceeded its finite action bound"


def explore(config: Config) -> dict[str, object]:
    initial = State()
    pending = deque([initial])
    parents: dict[State, tuple[State | None, str]] = {initial: (None, "initial")}
    depths = {initial: 0}
    report: dict[str, object] = {
        "config": asdict(config),
        "complete": True,
        "exhausted_state_space": False,
        "ok": True,
        "reachable_states": 1,
        "checked_states": 0,
        "transitions": 0,
        "healthy_drains_checked": 0,
        "terminal_states": 0,
        "stale_rejections_checked": 0,
        "gc_states": 0,
        "older_checkpoint_published_states": 0,
        "ambiguous_commit_states": 0,
        "max_trace_depth": 0,
        "counterexample": None,
        "limitations": [
            "Bounded exploration is not an unbounded correctness or consensus proof.",
            "Durable transitions are atomic; real fsync, corruption and replication are not tested.",
            "Single output table, ordered projection inputs, one durable stage and no external writers.",
            "Delta commit is an abstract monotone transaction ledger, not a protocol conformance test.",
            "Checkpoint progress never exceeds completed output; transaction history is retained.",
            "No multi-shard cuts, schema changes, partial updates or transaction-identity expiry are modeled.",
            "Liveness checks use a canonical healthy drain from each reached state, not arbitrary unfair schedules.",
        ],
    }

    def counterexample(state: State, actions: list[str], error: str, final: State) -> dict[str, object]:
        trace: list[str] = []
        current = state
        while parents[current][0] is not None:
            previous, action = parents[current]
            trace.append(action)
            assert previous is not None
            current = previous
        trace.reverse()
        return {"error": error, "trace": trace + actions, "state": asdict(final)}

    while pending:
        state = pending.popleft()
        report["checked_states"] += 1
        report["max_trace_depth"] = max(report["max_trace_depth"], depths[state])
        report["gc_states"] += int(state.gc_floor > 0)
        report["older_checkpoint_published_states"] += int(
            state.checkpoint_offset < len(state.delta_rows)
        )
        report["ambiguous_commit_states"] += int(
            state.stage is not None and committed_transaction(state, state.stage)
        )
        error = invariant_error(state, config)
        if error is not None:
            report["ok"] = False
            report["counterexample"] = counterexample(state, [], error, state)
            break
        final, drain_actions, error = healthy_drain(state, config)
        report["healthy_drains_checked"] += 1
        if error is not None:
            report["ok"] = False
            report["counterexample"] = counterexample(state, drain_actions, error, final)
            break
        successors = list(transitions(state, config))
        if not any(successor != state and action != "crash" for action, successor in successors):
            report["terminal_states"] += 1
        for action, successor in successors:
            report["transitions"] += 1
            report["stale_rejections_checked"] += int(action.startswith("stale_rejected:"))
            error = invariant_error(successor, config)
            if error is not None:
                report["ok"] = False
                report["counterexample"] = counterexample(state, [action], error, successor)
                break
            if successor not in parents:
                if len(parents) >= config.max_states:
                    report["ok"] = False
                    report["complete"] = False
                    report["stop_reason"] = "state limit reached"
                    break
                parents[successor] = (state, action)
                depths[successor] = depths[state] + 1
                pending.append(successor)
        if not report["ok"]:
            break
    report["reachable_states"] = len(parents)
    report["exhausted_state_space"] = bool(report["ok"] and not pending)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=2)
    parser.add_argument("--faults", type=int, default=1)
    parser.add_argument("--protocol", choices=PROTOCOLS, default="correct")
    parser.add_argument("--max-states", type=int, default=500_000)
    parser.add_argument("--expect-counterexample", action="store_true")
    args = parser.parse_args()
    try:
        config = Config(args.events, args.faults, args.protocol, args.max_states)
    except ValueError as error:
        parser.error(str(error))
    report = explore(config)
    print(json.dumps(report, indent=2, sort_keys=True))
    if not report["complete"]:
        return 2
    if args.expect_counterexample:
        return 0 if report["counterexample"] is not None else 1
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
