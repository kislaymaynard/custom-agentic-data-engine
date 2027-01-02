"""Finite full-snapshot activation specification; not a runtime or consensus proof."""

import argparse
from collections import deque
from dataclasses import asdict, dataclass, replace
import hashlib
import json
from pathlib import Path
import platform
import sys
import time


PROTOCOLS = ("correct", "split-publication", "unverified-activation", "missing-cas", "missing-fence", "retry-reactivates")


@dataclass(frozen=True)
class Config:
    cuts: int = 2
    faults: int = 1
    protocol: str = "correct"
    max_states: int = 250000

    def __post_init__(self):
        if type(self.cuts) is not int or not 1 <= self.cuts <= 3 or type(self.faults) is not int or not 0 <= self.faults <= 2:
            raise ValueError("use one to three cuts and zero to two crashes")
        if self.protocol not in PROTOCOLS or type(self.max_states) is not int or self.max_states < 1:
            raise ValueError("invalid protocol or state cap")


@dataclass(frozen=True)
class Attempt:
    phase: str = "idle"
    expected: int = 0
    epoch: int = 0


@dataclass(frozen=True)
class Commit:
    request: tuple[int, int, int]
    expected: int
    target: int
    proposed_epoch: int
    accepted_epoch: int


@dataclass(frozen=True)
class State:
    attempts: tuple[Attempt, ...]
    cursor: int = 0
    result: int = 0
    artifacts: tuple[int, ...] = (0,)
    verified: tuple[int, ...] = (0,)
    ledger: tuple[Commit, ...] = ()
    epoch: int = 0
    failures: int = 0
    online: bool = True


def _attempt(state: State, index: int, attempt: Attempt, **updates) -> State:
    attempts = list(state.attempts)
    attempts[index] = attempt
    return replace(state, attempts=tuple(attempts), **updates)


def transitions(state: State, config: Config):
    if not state.online:
        yield "recover", replace(state, online=True, epoch=state.epoch + 1)
        return
    if state.failures < config.faults:
        yield "crash", replace(state, failures=state.failures + 1, online=False)
    for index, attempt in enumerate(state.attempts):
        target = index + 1
        request = (index, attempt.epoch, attempt.expected)
        committed = next((record for record in state.ledger if record.request == request), None)
        if committed is not None:
            updates = {}
            if config.protocol == "retry-reactivates":
                updates = {"cursor": committed.target, "result": committed.target}
            yield f"resolve:{target}", _attempt(state, index, replace(attempt, phase="acknowledged"), **updates)
            continue
        if attempt.phase in ("idle", "rejected"):
            if target > state.cursor:
                yield f"propose:{target}", _attempt(state, index, Attempt("proposed", state.cursor, state.epoch))
        elif attempt.phase == "proposed":
            yield f"materialize:{target}", _attempt(state, index, replace(attempt, phase="materialized"), artifacts=tuple(sorted(set(state.artifacts) | {target})))
        elif attempt.phase == "materialized":
            yield f"verify:{target}", _attempt(state, index, replace(attempt, phase="verified"), verified=tuple(sorted(set(state.verified) | {target})))
            if config.protocol == "unverified-activation":
                yield f"skip-verification:{target}", _attempt(state, index, replace(attempt, phase="prepared"))
        elif attempt.phase == "verified":
            yield f"prepare:{target}", _attempt(state, index, replace(attempt, phase="prepared"))
        elif attempt.phase == "prepared":
            allowed = target > state.cursor and target in state.artifacts
            allowed = allowed and (config.protocol == "unverified-activation" or target in state.verified)
            allowed = allowed and (config.protocol == "missing-cas" or attempt.expected == state.cursor)
            allowed = allowed and (config.protocol == "missing-fence" or attempt.epoch == state.epoch)
            if not allowed:
                yield f"reject:{target}", _attempt(state, index, replace(attempt, phase="rejected"))
            elif config.protocol == "split-publication":
                yield f"cursor-only:{target}", replace(state, cursor=target)
            else:
                record = Commit(request, attempt.expected, target, attempt.epoch, state.epoch)
                yield f"activate:{target}", _attempt(state, index, replace(attempt, phase="committed"), cursor=target, result=target, ledger=state.ledger + (record,))


def invariant(state: State) -> str | None:
    if state.cursor != state.result:
        return "visible cursor/result mismatch"
    if state.result not in state.artifacts or state.result not in state.verified:
        return "active result is not durably materialized and verified"
    previous = 0
    requests = set()
    for record in state.ledger:
        if record.request in requests:
            return "request has duplicate committed outcomes"
        if record.expected != previous:
            return "accepted predecessor does not match committed chain"
        if record.target <= previous:
            return "committed targets are not monotone"
        if record.proposed_epoch != record.accepted_epoch:
            return "obsolete owner committed an activation"
        requests.add(record.request)
        previous = record.target
    if state.cursor != previous:
        return "active head differs from latest committed outcome"
    return None


def healthy_drain(state: State, config: Config) -> tuple[State, list[str], str | None]:
    actions = []
    for _ in range(40):
        error = invariant(state)
        if error is not None:
            return state, actions, error
        if state.cursor == config.cuts and state.online:
            return state, actions, None
        choices = [(name, following) for name, following in transitions(state, config) if name != "crash"]
        if not state.online:
            selected = next((choice for choice in choices if choice[0] == "recover"), None)
        else:
            selected = next((choice for choice in choices if choice[0].endswith(f":{config.cuts}")), None)
        if selected is None:
            return state, actions, "healthy schedule cannot reach greatest source cut"
        name, state = selected
        actions.append(name)
    return state, actions, "healthy schedule exceeded step bound"


def explore(config: Config) -> dict:
    initial = State(tuple(Attempt() for _ in range(config.cuts)))
    frontier = deque([initial])
    parents = {initial: None}
    checked = 0
    transitions_checked = 0
    drains = 0
    witness = None
    capped = False
    while frontier:
        state = frontier.popleft()
        checked += 1
        error = invariant(state)
        suffix = []
        witness_state = state
        if error is None and config.protocol == "correct":
            drained, suffix, error = healthy_drain(state, config)
            drains += 1
            if error is not None:
                witness_state = drained
        if error is not None:
            trace = []
            current = state
            while parents[current] is not None:
                current, action = parents[current]
                trace.append(action)
            witness = {"error": error, "trace": list(reversed(trace)), "healthy_suffix": suffix, "state": asdict(witness_state)}
            break
        for action, following in transitions(state, config):
            transitions_checked += 1
            if following in parents:
                continue
            if len(parents) >= config.max_states:
                capped = True
                break
            parents[following] = (state, action)
            frontier.append(following)
        if capped:
            break
    exhausted = not frontier and witness is None and not capped
    return {"config": asdict(config), "ok": exhausted, "exhausted_state_space": exhausted, "capped": capped, "reachable_states": len(parents), "checked_states": checked, "transitions_checked": transitions_checked, "healthy_drains_checked": drains, "counterexample": witness}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    if arguments.output.exists():
        parser.error("choose a fresh evidence directory")
    arguments.output.mkdir(parents=True)
    paths = [Path(__file__), Path("tests/test_source_activation_model.py"), Path("docs/source-activation-plan.md")]
    evidence = {"created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "python": sys.version, "platform": platform.platform(), "scope": "finite idealized full-snapshot specification; no runtime, consensus, latency or PB guarantee", "source_sha256": {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}, "cases": []}
    configs = [Config(cuts=cuts, faults=faults) for cuts, faults in ((2, 0), (2, 1), (2, 2), (3, 0), (3, 1))]
    configs += [Config(protocol=protocol) for protocol in PROTOCOLS if protocol != "correct"]
    for config in configs:
        result = explore(config)
        evidence["cases"].append(result)
        (arguments.output / "evidence.json").write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n")
        expected = result["ok"] if config.protocol == "correct" else result["counterexample"] is not None
        print(f"{config.protocol} / {config.cuts} cuts / {config.faults} crashes: {result['checked_states']} states {'PASS' if expected else 'FAIL'}", flush=True)
        if not expected:
            raise AssertionError("activation specification did not meet its declared check")


if __name__ == "__main__":
    main()
