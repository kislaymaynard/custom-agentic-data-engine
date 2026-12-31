"""Independent Delta snapshot/change checks and a real pinned-source stdio job."""

import argparse
import asyncio
from dataclasses import asdict
import hashlib
import importlib.metadata
from itertools import groupby
import json
from pathlib import Path
import platform
import random
import sys
import time

from deltalake import DeltaTable
from mcp import Client, StdioServerParameters

from custom_engine import DurableEngine, Event
from custom_engine.delta_source import DeltaCursor, DeltaSource


def compare_rows(actual: list[dict], expected: list[dict]) -> None:
    if sorted(actual, key=lambda row: row["seq"]) != sorted(expected, key=lambda row: row["seq"]):
        raise AssertionError("complete source rows differ from reference")


def validate_source(root: Path, seed: int) -> tuple[dict, list[Event]]:
    generator = random.Random(seed)
    events = [Event(index, generator.randrange(64), generator.randint(-100, 100), index, f"source-{seed}-{index}") for index in range(8192)]
    with DurableEngine(root) as engine:
        for start in range(0, len(events), 2048):
            engine.append(events[start:start + 2048])
            engine.process(2048)
            engine.publish()
    source = DeltaSource(root / "delta")
    initial = source.snapshot(0)
    compare_rows(DeltaTable(str(source.root), version=0).to_pyarrow_table().to_pylist(), [])
    cursor = initial.cursor
    cursor_path = root / "validated-cursor.json"
    cursor_path.write_text(json.dumps(asdict(cursor), sort_keys=True))
    accumulated = []
    cuts = [{"cursor": asdict(cursor), "rows": 0, "independent_snapshot_checked": True}]
    for version in range(1, 5):
        cursor = DeltaCursor(**json.loads(cursor_path.read_text()))
        changes = source.changes(cursor, version)
        accumulated.extend(asdict(event) for event in changes.events)
        expected = [asdict(event) for event in events[:version * 2048]]
        snapshot_rows = [asdict(event) for event in changes.snapshot.events]
        independent = DeltaTable(str(source.root), version=version).to_pyarrow_table().to_pylist()
        compare_rows(snapshot_rows, expected)
        compare_rows(independent, expected)
        compare_rows(accumulated, expected)
        if source.changes(cursor, version) != changes or source.changes(changes.snapshot.cursor, version).events:
            raise AssertionError("cursor retry/no-op semantics failed")
        cursor_path.write_text(json.dumps(asdict(changes.snapshot.cursor), sort_keys=True))
        cuts.append({"cursor": asdict(changes.snapshot.cursor), "rows": len(expected), "new_rows": len(changes.events), "independent_snapshot_checked": True, "accumulated_changes_checked": True, "identical_retry_checked": True})
    negatives = []
    expected = [asdict(event) for event in events]
    for name, broken in (("dropped-row", expected[:-1]), ("duplicated-row", expected + expected[:1])):
        try:
            compare_rows(broken, expected)
        except AssertionError:
            negatives.append(name)
        else:
            raise AssertionError("independent comparison failed its negative control")
    return {"seed": seed, "cuts": cuts, "negative_controls_detected": negatives, "scope": "serialized validated cursor; not a transactional downstream acknowledgement"}, events


async def validate_mcp(output: Path, table: Path, events: list[Event]) -> dict:
    calls = []

    def server(version):
        return StdioServerParameters(command=sys.executable, args=["-m", "agentic_engine.mcp_server", "--workspace", str(output / "mcp-runtime"), "--delta-table", str(table), "--delta-version", str(version)], cwd=Path.cwd())

    async def call(client, name, arguments=None, error=False):
        result = await client.call_tool(name, arguments or {})
        calls.append({"tool": name, "arguments": arguments or {}, "is_error": bool(result.is_error)})
        if bool(result.is_error) != error:
            raise AssertionError(f"unexpected MCP outcome: {name}: {result}")
        return result.structured_content

    receipts = []
    old_plan = None
    for version in (2, 4):
        async with Client(server(version), raise_exceptions=True) as client:
            catalog = await call(client, "inspect_catalog")
            cut = asdict(DeltaSource(table).snapshot(version).cursor)
            if catalog["datasets"][0]["source_cut"] != cut:
                raise AssertionError("catalog lost the pinned source cut")
            skill = await call(client, "describe_skill")
            plan = await call(client, "propose_job", {"dataset_id": "delta-pinned", "workers": 2, "chunk_size": 512, "skill_digest": skill["digest"]})
            if (await call(client, "query_memory", {"plan_id": plan["plan_id"]}))["observations"]:
                raise AssertionError("memory leaked across source cuts")
            if old_plan is not None:
                await call(client, "execute_job", {"plan_id": old_plan, "request_id": "stale-source-attempt"}, error=True)
            request = f"delta-version-{version}"
            arguments = {"plan_id": plan["plan_id"], "request_id": request}
            receipt = await call(client, "execute_job", arguments)
            if receipt["source_cut"] != cut or await call(client, "execute_job", arguments) != receipt:
                raise AssertionError("receipt/source cut or retry changed")
            encoded = (output / "mcp-runtime" / receipt["artifact_name"]).read_bytes()
            expected = [[key, sum(event.value for event in group)] for key, group in groupby(sorted(events[:version * 2048], key=lambda event: event.key), key=lambda event: event.key)]
            if json.loads(encoded)["groups"] != expected or hashlib.sha256(encoded).hexdigest() != receipt["artifact_sha256"]:
                raise AssertionError("Delta-backed job differs from raw-fixture reference")
            receipts.append(receipt)
            old_plan = plan["plan_id"]
        async with Client(server(version), raise_exceptions=True) as client:
            if (await call(client, "get_receipt", {"request_id": request}))["receipt"] != receipt:
                raise AssertionError("pinned-source receipt lost at restart")
            if await call(client, "execute_job", arguments) != receipt:
                raise AssertionError("restart retry did not preserve original receipt")
    return {"receipts": receipts, "calls": calls, "full_raw_fixture_aggregation_checked": True, "source_cut_memory_isolation_checked": True, "stale_plan_rejected": True, "restart_retry_checked": True, "scope": "scripted host, actual stdio MCP; no autonomous planner or Delta output commit"}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    if arguments.output.exists():
        parser.error("Choose a new output directory to preserve earlier evidence")
    output = arguments.output.resolve()
    output.mkdir(parents=True)
    paths = sorted([*Path("custom_engine").glob("*.py"), *Path("agentic_engine").glob("*.py"), Path(__file__), Path("tests/test_delta_source.py"), Path("docs/delta-source-plan.md"), Path("skills/execute-bounded-shard/SKILL.md"), Path("pyproject.toml"), Path("uv.lock")])
    manifest = {"created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "python": sys.version, "platform": platform.platform(), "packages": {name: importlib.metadata.version(name) for name in ("pyarrow", "deltalake", "mcp")}, "source_sha256": {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}}
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    evidence = {"sources": [], "scope": "bounded local source and integration correctness; no performance, PB, CDF or exactly-once claim"}
    first_events = None
    for seed in (101, 202, 303):
        result, events = validate_source(output / f"source-{seed}", seed)
        evidence["sources"].append(result)
        if first_events is None:
            first_events = events
        (output / "evidence.json").write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n")
        print(f"seed {seed}: five independent snapshots and four append ranges PASS", flush=True)
    evidence["mcp"] = asyncio.run(validate_mcp(output, output / "source-101/delta", first_events))
    (output / "evidence.json").write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n")
    print("Delta-backed stdio jobs at versions 2 and 4, restart/retry and memory isolation PASS", flush=True)


if __name__ == "__main__":
    main()
