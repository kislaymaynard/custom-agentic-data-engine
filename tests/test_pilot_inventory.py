from copy import deepcopy
import json
import unittest
from unittest.mock import patch

from agentic_engine.pilot_verify import host_gate
from deploy.sprint1.inventory import ROLES, compare, inventory


class InventoryTests(unittest.TestCase):
    def test_mock_inventory_binds_addresses_and_boot_ids(self):
        outputs, replies = [], []
        for n, role in enumerate(ROLES.values(), start=1):
            for key, value in (("Address", f"10.0.0.{n}"), ("Instance", f"instance-{n}")):
                outputs.append({"OutputKey": role + key, "OutputValue": value})
            replies.append(json.dumps(dict(boot=f"boot-{n}", interface="eth0", rx=2, tx=3)))
        with patch("deploy.sprint1.inventory.subprocess.check_output", side_effect=replies):
            hosts = inventory(outputs)
        report = {"transport": "ssh", "coordinator_boot": "boot-1",
                  "registrations": [{"host": "pilot-a", "boot": "boot-2"},
                                    {"host": "pilot-b", "boot": "boot-3"}],
                  "results": [{"exchange": {"local_ip": ip}} for ip in ("10.0.0.2", "10.0.0.3")]}
        host_gate(report, hosts)
        after = deepcopy(hosts)
        for row in after.values():
            row.update(rx=12, tx=23)
        self.assertEqual(compare(hosts, after)["pilot-a"], {"rx": 10, "tx": 20})
        after["pilot-a"]["tx"] = 0
        with self.assertRaises(ValueError):
            compare(hosts, after)
        for key in ("boot", "instance", "ip"):
            invalid = deepcopy(hosts)
            invalid["pilot-b"][key] = invalid["pilot-a"][key]
            with self.assertRaises(ValueError):
                host_gate(report, invalid)
            with self.assertRaises(ValueError):
                compare(hosts, invalid)
        with patch("deploy.sprint1.inventory.subprocess.check_output", return_value=replies[0]):
            with self.assertRaisesRegex(ValueError, "duplicate boot"):
                inventory(outputs)
