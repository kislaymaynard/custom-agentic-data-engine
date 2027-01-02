"""Independent reference for the fixed-width two-source shuffle study."""

import hashlib
from collections import Counter

from agentic_engine.pilot_verify import encode, require


def merge_partials(results):
    """Build publication rows only from the two workers' reported groups."""
    merged = {}
    for result in results:
        for key, count, value in result["groups"]:
            group = merged.setdefault(key, [0, 0])
            group[0] += count
            group[1] += value
    return [[key, *merged[key]] for key in sorted(merged)]


def verify_shuffle(plan, job, epoch, owners, results):
    size, seed, policy, profile = (plan[k] for k in ("bytes", "seed", "policy", "profile"))
    require(len(owners) == len(results) == 2 and type(size) is int and 2**21 <= size <= 2**31
            and size % 2**21 == 0 and type(seed) is int and 0 <= seed < 2**31, "bad dimensions")
    require(profile in ("uniform", "hot", "shift", "heldout") and policy in ("key", "stripe", "adaptive"),
            "unknown routing contract")
    blocks = size // (2 * 4096 * 256)
    loads = [[0] * blocks for _ in range(2)]
    counts, sums = [Counter(), Counter()], [Counter(), Counter()]
    for slot, response in enumerate(results):
        first = slot * blocks * 4096
        fields = dict(slot=slot, job=job, epoch=epoch, session=owners[slot], start=first, end=first + blocks * 4096)
        require(encode({k: response[k] for k in fields}) == encode(fields), "stale or misbound result")
        source, decisions = hashlib.sha256(), hashlib.sha256()
        streams = [hashlib.sha256(), hashlib.sha256()]
        selected = remote = 0
        prior = Counter()
        for page in range(blocks):
            split = set()
            if policy == "stripe":
                split = set(range(64))
            elif policy == "adaptive":
                split = {key for key in prior if prior[key] > 512}
            decisions.update(bytes([len(split)]) + bytes(sorted(split)))
            selected += len(split)
            prior = Counter()
            start = first + 4096 * page
            payload = hashlib.shake_128(seed.to_bytes(8, "big") + (start >> 12).to_bytes(8, "big")).digest(950272)
            for offset in range(4096):
                row = start + offset
                key = ((row >> 1) * 17 + seed) & 63
                if profile == "heldout" and (row & 511) < 256:
                    key = (page >> 5) & 3
                if profile in ("hot", "shift") and (row & 511) < 384:
                    key = 0 if profile == "hot" else (page >> 3) & 1
                value = ((row * 31 + seed) % 2001) - 1000
                data = (row.to_bytes(8, "big") + key.to_bytes(8, "big") +
                        value.to_bytes(8, "big", signed=True) + payload[232*offset:232*(offset+1)])
                source.update(data)
                dest = (row & 1) if key in split else (key & 1)
                streams[dest].update(data)
                remote += dest != slot
                loads[dest][page] += 1
                counts[dest][key] += 1
                sums[dest][key] += value
                prior[key] += 1
        require(response["input_sha256"] == source.hexdigest()
                and response["retained_sha256"] == streams[slot].hexdigest(), "wrong source or retained bytes")
        require(response["choices_sha256"] == decisions.hexdigest() and response["selected_keys"] == selected,
                "routing memory mismatch")
        tx, rx = response["exchange"], results[1-slot]["exchange"]
        expected = dict(bytes=remote * 256, sha256=streams[1-slot].hexdigest())
        require(encode(tx["sent"]) == encode(expected) == encode(rx["received"]), "misrouted payload")
        require(tx["frames"] == blocks and tx["local_ip"] == rx["peer_ip"]
                and type(tx["transfer_ns"]) is int and tx["transfer_ns"] > 0, "wrong exchange metadata")
    require(sum(r["exchange"]["sent"]["bytes"] for r in results) == size // 2, "wrong exchange volume")
    for slot, result in enumerate(results):
        expected = [[key, counts[slot][key], sums[slot][key]] for key in sorted(counts[slot])]
        require(encode(result["groups"]) == encode(expected) and encode(result["loads"]) == encode(loads[slot]),
                "wrong reducer totals or loads")
    reference = [[key, counts[0][key] + counts[1][key], sums[0][key] + sums[1][key]] for key in range(64)]
    merged = merge_partials(results)
    require(encode(merged) == encode(reference), "incorrect partial merge")
    return merged
