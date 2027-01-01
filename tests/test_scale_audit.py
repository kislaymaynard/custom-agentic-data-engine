from binascii import crc32
from collections import Counter
import unittest

from experiments.scale_audit import ARCHIVE, audit, histogram, routing


class ScaleAuditTests(unittest.TestCase):
    def test_hand_routing(self):
        # PRCP goes to 0 and SNOW goes to 1. Both source workers send one partial.
        pairs = {(0, "PRCP"): 3, (0, "SNOW"): 2, (1, "PRCP"): 1, (1, "SNOW"): 4}
        case = routing(pairs, 2)
        self.assertEqual(case["rows_by_reducer"], [4, 6])
        self.assertEqual(case["partials_by_reducer"], [2, 2])
        self.assertEqual(case["remote_rows"], 3)
        self.assertEqual(case["remote_partials"], 2)
        self.assertEqual(case["largest_row_share"], 0.6)
        local = routing(pairs, 1)
        self.assertEqual((local["remote_rows"], local["remote_partials"]), (0, 0))

    def test_invalid_reference(self):
        line = "0\tPRCP\t1\t0\t0\t31\t10\n"
        with self.assertRaisesRegex(ValueError, "duplicate"):
            histogram([line, line], 1, 2)
        for blocks, size in [(2, 1), (1, 2)]:
            with self.assertRaisesRegex(ValueError, "incomplete"):
                histogram([line], blocks, size)
        with self.assertRaisesRegex(ValueError, "bad reference"):
            histogram([line.replace("0\tPRCP", "-1\tPRCP")], 1, 1)

    def test_archived_scope(self):
        data = audit()
        self.assertEqual(data["observed_hosts_per_run"], 1)
        self.assertIsNone(data["interhost_shuffle_bytes"])
        self.assertIsNone(data["distributed_capacity_B_per_s"])
        self.assertFalse(data["petabyte_claim_supported"])
        for case in data["archived_replays"].values():
            self.assertEqual(case["logical_input_bytes"], data["base_sample"]["framed_bytes_per_format"]
                             * data["replay_cycles_per_format"])
            self.assertGreater(case["reader_processes_over_run"], data["observed_hosts_per_run"])
            self.assertEqual(case["retry_bytes"], 16_000_000)
            self.assertGreater(case["scheduled_to_commit_p99_ms"], 1_000)

    def test_routing_by_independent_matrix(self):
        data = audit()
        by_key = Counter()
        entries = []
        for line in (ARCHIVE / "reference.tsv").read_text().splitlines():
            i, key, n, *_ = line.split()
            by_key[key] += int(n)
            entries.append((int(i), crc32(key.encode()), int(n)))
        self.assertEqual(sum(by_key.values()), data["base_sample"]["rows"])
        self.assertEqual(by_key.most_common(1), [("PRCP", 15_116_945)])
        for case in data["hypothetical_routing_one_base_sample"]:
            n = case["workers"]
            for measure, index in [("rows", 2), ("partials", None)]:
                matrix = Counter()
                for item in entries:
                    matrix[item[0] % n, item[1] % n] += 1 if index is None else item[index]
                local = sum(matrix[i, i] for i in range(n))
                self.assertEqual(matrix.total() - local, case[f"remote_{measure}"])
                self.assertEqual([sum(matrix[i, j] for i in range(n)) for j in range(n)],
                                 case[f"{measure}_by_reducer"])
            self.assertGreaterEqual(case["largest_row_share"], data["base_sample"]["hottest_share"])
