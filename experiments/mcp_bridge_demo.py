"""Exercise a real local stdio MCP server, durable receipts and parallel workers."""

import argparse
import asyncio
import hashlib
import importlib.metadata
from itertools import groupby
import json
from pathlib import Path
import platform
import sys
import time

from mcp import Client, StdioServerParameters

from agentic_engine.control import fixture


async def demonstrate(output: Path) -> dict:
    workspace = output.resolve() / "runtime"
    server = StdioServerParameters(command=sys.executable, args=["-m", "agentic_engine.mcp_server", "--workspace", str(workspace)], cwd=Path.cwd())
    calls = []

    async def call(client, tool, arguments=None, expected_error=False):
        started = time.perf_counter_ns()
        result = await client.call_tool(tool, arguments or {})
        calls.append({"tool": tool, "arguments": arguments or {}, "duration_ns": time.perf_counter_ns() - started, "is_error": bool(result.is_error), "logical_payload_bytes": len(json.dumps(arguments or {}).encode()) + len(result.model_dump_json().encode())})
        if bool(result.is_error) != expected_error:
            raise AssertionError(f"unexpected tool result: {tool}: {result}")
        return result.structured_content

    async with Client(server, raise_exceptions=True) as client:
        protocol = client.protocol_version
        if protocol != "2026-07-28":
            raise AssertionError(f"unexpected protocol version {protocol}")
        listed = await client.list_tools()
        catalog = await call(client, "inspect_catalog")
        skill = await call(client, "describe_skill")
        await call(client, "propose_job", {"dataset_id": "demo-101", "workers": True, "chunk_size": 1024, "skill_digest": skill["digest"]}, expected_error=True)
        proposal = await call(client, "propose_job", {"dataset_id": "demo-101", "workers": 2, "chunk_size": 1024, "skill_digest": skill["digest"]})
        before = await call(client, "query_memory", {"plan_id": proposal["plan_id"]})
        if before["observations"]:
            raise AssertionError("fresh workspace had earlier observations")
        arguments = {"plan_id": proposal["plan_id"], "request_id": "mcp-demo-1"}
        receipt = await call(client, "execute_job", arguments)
        if await call(client, "execute_job", arguments) != receipt:
            raise AssertionError("completed retry changed the receipt")
        resource = await client.read_resource(receipt["receipt_uri"])
        if json.loads(resource.contents[0].text)["receipt"] != receipt:
            raise AssertionError("receipt resource disagrees with tool output")
    async with Client(server, raise_exceptions=True) as client:
        recovered = await call(client, "get_receipt", {"request_id": "mcp-demo-1"})
        if recovered["receipt"] != receipt:
            raise AssertionError("server restart lost the completed receipt")
        if await call(client, "execute_job", arguments) != receipt:
            raise AssertionError("restart retry changed original execution evidence")
        memory = await call(client, "query_memory", {"plan_id": proposal["plan_id"]})
        if len(memory["observations"]) != 1:
            raise AssertionError("memory did not persist or retries duplicated observations")
    artifact_path = workspace / receipt["artifact_name"]
    encoded = artifact_path.read_bytes()
    artifact = json.loads(encoded)
    source = sorted(fixture())
    expected = [[key, sum(value for _, value in group)] for key, group in groupby(source, key=lambda row: row[0])]
    if artifact["groups"] != expected or hashlib.sha256(encoded).hexdigest() != receipt["artifact_sha256"]:
        raise AssertionError("independent full-source reference or artifact integrity failed")
    return {"protocol_version": protocol, "listed_tools": [tool.name for tool in listed.tools], "catalog": catalog, "proposal": proposal, "receipt": receipt, "calls": calls, "full_source_oracle_passed": True, "restart_receipt_and_memory_passed": True, "strict_boolean_argument_rejected": True, "memory_observations_after_retries": len(memory["observations"]), "scope": "scripted client, actual stdio MCP and local processes; no LLM reasoning, scale/speedup benchmark, distributed recovery or Delta publication"}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    if arguments.output.exists():
        parser.error("use a new output path to preserve earlier evidence")
    arguments.output.mkdir(parents=True)
    sources = sorted([*Path("agentic_engine").glob("*.py"), *Path("custom_engine").glob("*.py"), Path(__file__), *Path("tests").glob("test_*control*.py"), Path("tests/test_mcp_server.py"), Path("skills/execute-bounded-shard/SKILL.md"), Path("pyproject.toml"), Path("uv.lock"), Path("docs/mcp-bridge-plan.md")])
    manifest = {"created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "python": sys.version, "platform": platform.platform(), "packages": {name: importlib.metadata.version(name) for name in ("mcp", "mcp-types", "pydantic")}, "source_sha256": {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in sources}}
    (arguments.output / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    result = asyncio.run(demonstrate(arguments.output))
    (arguments.output / "evidence.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"protocol": result["protocol_version"], "rows": result["receipt"]["rows"], "started_workers": len(result["receipt"]["started_worker_pids"]), "observed_data_workers": len(result["receipt"]["data_worker_pids"]), "full_reference": True, "receipt_and_memory_survive_restart": True, "scope": result["scope"]}, indent=2))


if __name__ == "__main__":
    main()
