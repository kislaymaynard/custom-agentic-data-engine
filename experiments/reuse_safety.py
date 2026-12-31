"""Bounded randomized ledger audits and deliberately broken negative controls."""

from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import random
import time

from agentic_engine.reuse import Ledger, ReuseRejected, leaf, make_plan, make_segment, merge, source_range


def audit(ledger: Ledger) -> dict:
    protected = set()

    def visit(node_id):
        if node_id in protected:
            return
        if node_id not in ledger._nodes or node_id not in ledger._artifacts:
            raise AssertionError("protected dependency is missing")
        protected.add(node_id)
        for child in ledger._nodes[node_id].children:
            visit(child.node_id)

    expected_references = Counter()
    for activation_id in ledger._pins.values():
        receipt = ledger._activations[activation_id]
        root_id = ledger._plans[receipt.plan_id].root.node_id
        expected_references[root_id] += 1
        visit(root_id)
    for node_id in protected:
        for child in ledger._nodes[node_id].children:
            expected_references[child.node_id] += 1
    if protected != set(ledger._artifacts) or protected != set(ledger._nodes):
        raise AssertionError("retained artifacts/nodes differ from independently traced obligations")
    if ledger.strategy == "frontier" and dict(expected_references) != ledger._references:
        raise AssertionError("incremental reference counts differ from independent incoming-edge counts")
    if set(ledger._activations) != set(ledger._pins.values()):
        raise AssertionError("unprotected activation metadata was retained")
    if set(ledger._requests.values()) != set(ledger._activations):
        raise AssertionError("request receipts do not match protected generations")
    if len(protected) > ledger.max_live_artifacts:
        raise AssertionError("artifact count exceeds its declared budget")
    return {"protected_artifacts": len(protected), "protected_generations": len(ledger._activations), "pins": len(ledger._pins)}


def _plan(revision: int):
    segments = tuple(make_segment(f"part-{index}", ((index, index + 1), (0, 1))) for index in range(4))
    branches = tuple(leaf(segment, multiplier=revision + 1 if index == revision % 4 else 1) for index, segment in enumerate(segments))
    return make_plan(merge((merge(branches[:2]), merge(branches[2:]))), tuple(source_range(segment) for segment in segments))


def randomized_trace(seed: int, operations: int) -> dict:
    generator = random.Random(seed)
    ledgers = [Ledger(strategy, max_live_artifacts=24) for strategy in ("dependency-trace", "frontier")]
    pin_ids = []
    counts = Counter()
    checks = []
    epoch = 1
    for operation in range(operations):
        choice = generator.choice(("activate", "activate", "pin", "unpin", "fence", "stale"))
        if choice == "pin" and ledgers[0].active_id is not None:
            pin_id = f"hold-{operation}"
            for ledger in ledgers:
                ledger.pin(pin_id, ledger.active_id)
            pin_ids.append(pin_id)
            counts["pins"] += 1
        elif choice == "unpin" and pin_ids:
            pin_id = pin_ids.pop(generator.randrange(len(pin_ids)))
            for ledger in ledgers:
                ledger.unpin(pin_id)
            counts["unpins"] += 1
        elif choice == "fence":
            epoch += 1
            for ledger in ledgers:
                ledger.fence(epoch)
            counts["fences"] += 1
        else:
            plan = _plan(generator.randrange(12))
            rejected = []
            for ledger in ledgers:
                before = ledger.snapshot()
                try:
                    ledger.activate(plan, expected_predecessor=ledger.active_id, epoch=epoch - 1 if choice == "stale" and epoch > 1 else epoch, request_id=operation + 1)
                except ReuseRejected:
                    if ledger.snapshot() != before:
                        raise AssertionError("rejection changed ledger state")
                    rejected.append(True)
                else:
                    rejected.append(False)
            if rejected[0] != rejected[1]:
                raise AssertionError("strategies admitted different work")
            counts["rejections" if rejected[0] else "activations"] += 1
        observations = [audit(ledger) for ledger in ledgers]
        if observations[0] != observations[1]:
            raise AssertionError("strategies retain different live obligations")
        if ledgers[0]._artifacts != ledgers[1]._artifacts or ledgers[0]._pins != ledgers[1]._pins:
            raise AssertionError("trace and frontier disagree on artifact contents or authority")
        checks.append({"operation": operation, "choice": choice, **observations[0]})
    return {"seed": seed, "operations": operations, "counts": dict(counts), "checks": checks, "passed": True}


def negative_controls() -> dict:
    previous, current = _plan(0), _plan(1)
    ledger = Ledger("frontier", 24)
    receipt = ledger.activate(previous, None, 1, 1)
    ledger.pin("reader", receipt.activation_id)
    correct = ledger.activate(current, ledger.active_id, 1, 2)
    stale_result_detected = receipt.groups != correct.groups
    del ledger._artifacts[previous.root.node_id]
    missing_pin_detected = False
    try:
        audit(ledger)
    except AssertionError:
        missing_pin_detected = True
    if not stale_result_detected or not missing_pin_detected:
        raise AssertionError("negative controls failed to expose deliberately broken behavior")
    return {
        "stale_root_value_differs_from_required_result": stale_result_detected,
        "deliberate_pinned_artifact_deletion_detected": missing_pin_detected,
        "scope": "diagnostic controls intentionally bypass/mutate trusted internals; not competitive policies or a security proof",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--operations", type=int, default=200)
    arguments = parser.parse_args()
    if arguments.output.exists() or arguments.operations < 1:
        parser.error("choose a new output and positive operation count")
    sources = [Path(__file__), Path("agentic_engine/reuse.py"), Path("tests/test_reuse.py"), Path("tests/test_reuse_benchmark.py")]
    result = {
        "created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "scope": "three bounded trusted-local randomized traces; fresh traversal/incoming-edge audits after every operation; not exhaustive or distributed",
        "source_sha256": {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in sources},
        "traces": [randomized_trace(seed, arguments.operations) for seed in (101, 202, 303)],
        "negative_controls": negative_controls(),
    }
    arguments.output.parent.mkdir(parents=True, exist_ok=True)
    with arguments.output.open("x") as destination:
        json.dump(result, destination, indent=2, sort_keys=True)
        destination.write("\n")
    print(json.dumps({"traces": len(result["traces"]), "operations_per_trace": arguments.operations, "all_passed": True, "negative_controls": result["negative_controls"]}, sort_keys=True))


if __name__ == "__main__":
    main()
