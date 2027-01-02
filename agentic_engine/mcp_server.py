"""Local stdio MCP adapter; no network listener or arbitrary storage access."""

import argparse
import json
from pathlib import Path

from mcp.server import MCPServer
from pydantic import StrictInt

from agentic_engine.control import ControlPlane
from custom_engine.delta_source import DeltaSource


def create_server(control: ControlPlane) -> MCPServer:
    server = MCPServer("Custom data-agent research", version="0.1.0", log_level="WARNING")

    @server.tool(structured_output=True)
    def inspect_catalog() -> dict[str, object]:
        """Inspect preconfigured immutable dataset handles without returning raw rows."""
        return control.catalog()

    @server.tool(structured_output=True)
    def describe_skill() -> dict[str, object]:
        """Read the approved fixed operator's content identity and execution limits."""
        return control.skill()

    @server.tool(structured_output=True)
    def propose_job(dataset_id: str, workers: StrictInt, chunk_size: StrictInt, skill_digest: str) -> dict[str, object]:
        """Create a bounded proposal; this does not execute or publish anything."""
        return control.propose(dataset_id, workers, chunk_size, skill_digest)

    @server.tool(structured_output=True)
    def query_memory(plan_id: str) -> dict[str, object]:
        """Read exact-context advisory observations; never waive the verifier."""
        return control.memory(plan_id)

    @server.tool(structured_output=True)
    def execute_job(plan_id: str, request_id: str) -> dict[str, object]:
        """Run a bounded local parallel job through mandatory independent checks."""
        return control.execute(plan_id, request_id)

    @server.tool(structured_output=True)
    def get_receipt(request_id: str) -> dict[str, object]:
        """Resolve a stable request after an ambiguous response; no automatic rerun."""
        return control.receipt(request_id)

    @server.resource("data://catalog")
    def catalog() -> str:
        return json.dumps(control.catalog(), sort_keys=True)

    @server.resource("data://skills/execute-bounded-shard")
    def instructions() -> str:
        return control._skill_path.read_text()

    @server.resource("data://receipts/{request_id}")
    def receipt(request_id: str) -> str:
        return json.dumps(control.receipt(request_id), sort_keys=True)

    return server


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--delta-table", type=Path)
    parser.add_argument("--delta-version", type=int)
    arguments = parser.parse_args()
    if (arguments.delta_table is None) != (arguments.delta_version is None):
        parser.error("--delta-table and --delta-version must be specified together")
    datasets = None if arguments.delta_table is None else {"delta-pinned": DeltaSource(arguments.delta_table).snapshot(arguments.delta_version)}
    control = ControlPlane(arguments.workspace, datasets)
    try:
        create_server(control).run(transport="stdio")
    finally:
        control.close()


if __name__ == "__main__":
    main()
