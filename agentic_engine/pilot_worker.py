"""One bounded integer aggregation assignment. This file also runs alone over SSH."""

import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import time


LIMIT = 64 * 1024
RECORD = struct.Struct(">qq")


def wire(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode() + b"\n"


def read(stream):
    data = stream.readline(LIMIT + 1)
    if not data.endswith(b"\n") or len(data) > LIMIT:
        raise ValueError("missing or oversized frame")
    frame = json.loads(data)
    if wire(frame) != data:
        raise ValueError("noncanonical frame")
    return frame


def boot_id():
    path = Path("/proc/sys/kernel/random/boot_id")
    if path.is_file():
        return path.read_text().strip()
    if sys.platform == "darwin":
        return subprocess.check_output(["sysctl", "-n", "kern.bootsessionuuid"], text=True).strip()
    raise RuntimeError("host boot identity unavailable")


def keypair(tmp):
    cert, key = tmp / "cert.pem", tmp / "key.pem"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-sha256",
                    "-nodes", "-keyout", str(key), "-out", str(cert), "-days", "1",
                    "-subj", "/CN=" + secrets.token_hex(16)],
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True, timeout=15)
    return cert.read_text()


def channel(tmp, peer_cert, server):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER if server else ssl.PROTOCOL_TLS_CLIENT)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    if not server:
        ctx.check_hostname = False  # Verify the exact per-attempt peer certificate below.
    ctx.verify_mode = ssl.CERT_REQUIRED
    ctx.load_verify_locations(cadata=peer_cert)
    ctx.load_cert_chain(tmp / "cert.pem", tmp / "key.pem")
    return ctx


def map_split(start, end, seed):
    """Generate and read a fixed-width partition in at most 64 KiB of record scratch."""
    totals = {}
    digest = hashlib.sha256()
    for first in range(start, end, 4096):
        block = bytearray(min(4096, end - first) * RECORD.size)
        for index in range(first, min(first + 4096, end)):
            key = (index * 17 + seed) % 64
            value = seed + (index + 1 if index % 3 else -index - 1)
            RECORD.pack_into(block, (index - first) * RECORD.size, key, value)
        digest.update(block)
        for key, value in RECORD.iter_unpack(block):
            group = totals.setdefault(key, [0, 0])
            group[0] += 1
            group[1] += value
    return totals, digest.hexdigest()


def receipt(data, sender, receiver):
    return {"from": sender, "to": receiver, "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest()}


def exchange(tls, task, totals):
    slot = task["slot"]
    dest = 1 - slot
    binding = {k: task[k] for k in ("job", "epoch", "owners")}
    send = wire({**binding, "from": slot, "to": dest,
                 "groups": [[k, *totals[k]] for k in sorted(totals) if k % 2 == dest]})
    if slot == 0:
        tls.sendall(send)
    with tls.makefile("rb") as stream:
        msg = read(stream)
    if task.get("exit_mid_exchange") and slot == 1:
        raise SystemExit(73)
    if slot == 1:
        tls.sendall(send)
    received = wire(msg)
    groups = msg.pop("groups")
    if msg != {**binding, "from": dest, "to": slot} or not isinstance(groups, list):
        raise ValueError("wrong peer, job or epoch")
    seen = set()
    for key, n, total in groups:
        if (any(type(v) is not int for v in (key, n, total)) or key in seen or key % 2 != slot
                or key not in totals or n <= 0):
            raise ValueError("invalid partial")
        seen.add(key)
        totals[key][0] += n
        totals[key][1] += total
    return {"sent": receipt(send, slot, dest), "received": receipt(received, dest, slot),
            "local_ip": tls.getsockname()[0], "peer_ip": tls.getpeername()[0]}


BLOCK = 4096
ROW = struct.Struct(">QQq232s")
FRAME = struct.Struct(">32sII")


def take_frame(reader, binding, ordinal):
    header = reader.read(FRAME.size)
    if len(header) != FRAME.size:
        raise EOFError("truncated shuffle header")
    tag, index, length = FRAME.unpack(header)
    if tag != binding or index != ordinal or length > BLOCK * ROW.size or length % ROW.size:
        raise ValueError("invalid shuffle frame")
    data = reader.read(length)
    if len(data) != length:
        raise EOFError("truncated shuffle body")
    return data


def route_block(task, index, split, source):
    """Select a route with prior-block information only. Keep both halves unaggregated."""
    seed, slot, profile = task["seed"], task["slot"], task["profile"]
    start = task["start"] + index * BLOCK
    suffix = hashlib.shake_128(struct.pack(">QQ", seed, start // BLOCK)).digest(BLOCK * 232)
    threshold = {"uniform": 0, "hot": 384, "shift": 384, "heldout": 256}[profile]
    dominant = {"uniform": 0, "hot": 0, "shift": (index // 8) % 2, "heldout": (index // 32) % 4}[profile]
    counts = [0] * 64
    outgoing, retained = bytearray(), bytearray()
    for j in range(BLOCK):
        i = start + j
        key = dominant if j % 512 < threshold else (i // 2 * 17 + seed) % 64
        value = (i * 31 + seed) % 2001 - 1000
        data = ROW.pack(i, key, value, suffix[232*j:232*(j+1)])
        source.update(data)
        dest = (i if key in split else key) % 2
        (retained if dest == slot else outgoing).extend(data)
        counts[key] += 1
    return retained, outgoing, counts


def shuffle(tls, task):
    slot, policy = task["slot"], task["policy"]
    if task["start"] % BLOCK or task["end"] % BLOCK or policy not in ("key", "stripe", "adaptive"):
        raise ValueError("invalid shuffle assignment")
    blocks = (task["end"] - task["start"]) // BLOCK
    if not 1 <= blocks <= 1024:
        raise ValueError("shuffle exceeds block budget")
    binding = [task["job"], task["epoch"], task["owners"]]
    tags = [hashlib.sha256(wire([*binding, sender])).digest() for sender in (0, 1)]
    source, retained, sent, received, choices = (hashlib.sha256() for _ in range(5))
    split = set(range(64)) if policy == "stripe" else set()
    totals, loads = {}, []
    sent_bytes = received_bytes = selected = transfer_ns = 0
    with tls.makefile("rb") as reader:
        for index in range(blocks):
            choices.update(bytes([len(split), *sorted(split)]))
            selected += len(split)
            local, outgoing, counts = route_block(task, index, split, source)
            if policy == "adaptive":
                split = {k for k, size in enumerate(counts) if size > BLOCK // 8}
            header = FRAME.pack(tags[slot], index, len(outgoing))
            started = time.monotonic_ns()
            # Complementary order bounds buffering even if a single destination owns all rows.
            if slot == 0:
                tls.sendall(header + outgoing)
            incoming = take_frame(reader, tags[1-slot], index)
            if slot == 1:
                tls.sendall(header + outgoing)
            transfer_ns += time.monotonic_ns() - started
            retained.update(local)
            sent.update(outgoing)
            received.update(incoming)
            sent_bytes += len(outgoing)
            received_bytes += len(incoming)
            loads.append((len(local) + len(incoming)) // ROW.size)
            for data in (local, incoming):
                for _, key, value, _ in ROW.iter_unpack(data):
                    if key >= 64:
                        raise ValueError("unexpected key")
                    group = totals.setdefault(key, [0, 0])
                    group[0] += 1
                    group[1] += value
    return dict(input_sha256=source.hexdigest(), retained_sha256=retained.hexdigest(),
                groups=[[k, *totals[k]] for k in sorted(totals)], loads=loads,
                choices_sha256=choices.hexdigest(), selected_keys=selected,
                exchange=dict(local_ip=tls.getsockname()[0], peer_ip=tls.getpeername()[0],
                              transfer_ns=transfer_ns, frames=blocks,
                              sent=dict(bytes=sent_bytes, sha256=sent.hexdigest()),
                              received=dict(bytes=received_bytes, sha256=received.hexdigest())))


def main(tmp):
    token = secrets.token_hex(16)
    hello = {"type": "hello", "v": 1, "session": token, "boot": boot_id(),
             "pid": os.getpid(), "cert": keypair(tmp)}
    sys.stdout.buffer.write(wire(hello))
    sys.stdout.flush()
    task = read(sys.stdin.buffer)
    slot, owners = task["slot"], task["owners"]
    if (task["v"] != 1 or len(owners) not in (1, 2) or not 0 <= slot < len(owners)
            or token != owners[slot] or not 0 <= task["start"] < task["end"] <= 62_500_000):
        raise ValueError("invalid assignment")
    listener = None
    if len(owners) == 2:
        ctx = channel(tmp, task["peer_cert"], slot == 0)
        endpoint = task["ip"], task["port"]
        if slot == 0:
            listener = socket.create_server(endpoint, backlog=1)
            listener.settimeout(task["timeout"])
            sys.stdout.buffer.write(wire({"type": "ready", "port": listener.getsockname()[1]}))
            sys.stdout.flush()
    (tmp / "key.pem").unlink()
    result = {k: task[k] for k in ("job", "slot", "epoch", "start", "end")}
    result["session"] = token
    bulk = task.get("operator") == "row-shuffle-v1"
    if not bulk:
        totals, checksum = map_split(task["start"], task["end"], task["seed"])
    elif len(owners) != 2:
        raise ValueError("shuffle requires two workers")
    transfer = None
    if len(owners) == 2:
        if listener:
            with listener:
                raw, _ = listener.accept()
        else:
            raw = socket.create_connection(endpoint, timeout=task["timeout"])
        with raw:
            raw.settimeout(task["timeout"])
            with ctx.wrap_socket(raw, server_side=slot == 0) as tls:
                if tls.getpeercert(binary_form=True) != ssl.PEM_cert_to_DER_cert(task["peer_cert"]):
                    raise ValueError("unexpected peer certificate")
                if bulk:
                    sys.stdout.buffer.write(wire({**result, **shuffle(tls, task)}))
                    return
                transfer = exchange(tls, task, totals)
    groups = [[k, *totals[k]] for k in sorted(totals) if k % len(owners) == slot]
    sys.stdout.buffer.write(wire({**result, "input_sha256": checksum,
                                  "exchange": transfer, "groups": groups}))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        main(Path(directory))
