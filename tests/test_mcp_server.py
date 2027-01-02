from pathlib import Path
import tempfile
import unittest

try:
    from mcp import Client
except ImportError:
    Client = None

from agentic_engine.control import ControlPlane, fixture


@unittest.skipIf(Client is None, "install the optional agentic extra for MCP integration tests")
class MCPTests(unittest.IsolatedAsyncioTestCase):
    async def test_tools_resources_and_strict_argument_validation(self):
        from agentic_engine.mcp_server import create_server

        with tempfile.TemporaryDirectory() as temporary:
            control = ControlPlane(Path(temporary), {"test": fixture(rows=2048)})
            try:
                async with Client(create_server(control), raise_exceptions=True) as client:
                    self.assertEqual(client.protocol_version, "2026-07-28")
                    tools = await client.list_tools()
                    self.assertEqual(len(tools.tools), 6)
                    skill = (await client.call_tool("describe_skill")).structured_content
                    result = await client.call_tool("propose_job", {"dataset_id": "test", "workers": True, "chunk_size": 256, "skill_digest": skill["digest"]})
                    self.assertTrue(result.is_error)
                    result = await client.call_tool("propose_job", {"dataset_id": "test", "workers": 1, "chunk_size": 256, "skill_digest": skill["digest"]})
                    self.assertFalse(result.is_error)
                    self.assertEqual(result.structured_content["status"], "proposal_only")
                    resource = await client.read_resource("data://skills/execute-bounded-shard")
                    self.assertIn("stable request identity", resource.contents[0].text)
            finally:
                control.close()
