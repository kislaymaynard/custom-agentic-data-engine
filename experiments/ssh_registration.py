"""Optional SSH transport negative control. Only loopback and a fixed worker command are allowed."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile

import asyncssh  # Test-only. See deploy/sprint1/README.md for the isolated command.


async def check(temp, output):
    source = Path("agentic_engine/pilot_worker.py").read_text()
    expected = "python3 -I -u -c " + shlex.quote(source)
    registrations = []

    async def worker(process):
        if process.command != expected:
            process.exit(1)
            return
        # Never evaluate a client-supplied command. Launch the independent local copy.
        child = await asyncio.create_subprocess_exec(
            sys.executable, "-I", "-u", "-c", source, stdout=asyncio.subprocess.PIPE,
            stdin=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        try:
            hello = await asyncio.wait_for(child.stdout.readline(), 15)
            registrations.append(json.loads(hello))
            process.stdout.write(hello)
            await process.stdin.read(1)  # No task may be sent to these co-located aliases.
        finally:
            if child.returncode is None:
                child.kill()
            await child.wait()
            process.exit(0)

    key = asyncssh.generate_private_key("ssh-ed25519")
    client = asyncssh.generate_private_key("ssh-ed25519")
    client.write_private_key(temp / "client")
    (temp / "client").chmod(0o600)
    client.write_public_key(temp / "client.pub")
    config = temp / "config"
    ssh = shutil.which("ssh")
    if not ssh:
        raise RuntimeError("OpenSSH client required")
    async with await asyncssh.listen("127.0.0.1", 0, server_host_keys=[key], encoding=None,
                                     authorized_client_keys=str(temp / "client.pub"),
                                     process_factory=worker) as listener:
        port = listener.get_port()
        (temp / "known_hosts").write_bytes(f"[127.0.0.1]:{port} ".encode() + key.export_public_key())
        config.write_text(f"""Host local-a local-b
    HostName 127.0.0.1
    Port {port}
    IdentityFile "{temp}/client"
    UserKnownHostsFile "{temp}/known_hosts"
    IdentitiesOnly yes
    IdentityAgent none
""")
        launcher = temp / "ssh"
        launcher.write_text(f'#!/bin/sh\nexec {shlex.quote(ssh)} -F {shlex.quote(str(config))} "$@"\n')
        launcher.chmod(0o700)
        directory = temp / "job"
        cmd = [".venv/bin/python", "-m", "agentic_engine.pilot", str(directory), "--size", "4096",
               "--hosts", "local-a", "local-b", "--address", "10.0.0.20", "--port", "9443"]
        proc = await asyncio.create_subprocess_exec(*cmd, stderr=subprocess.PIPE,
                                                   env=dict(os.environ, PATH=str(temp) + os.pathsep + os.environ["PATH"]))
        _, err = await asyncio.wait_for(proc.communicate(), timeout=45)
        if (proc.returncode == 0 or b"require distinct boot IDs" not in err or len(registrations) != 2
                or len({item["boot"] for item in registrations}) != 1
                or len({item["session"] for item in registrations}) != 2
                or (directory / "trace.jsonl").exists() or (directory / "sink").exists()):
            raise RuntimeError(f"unexpected control result, registered={len(registrations)}, {err[-350:]!r}")
    with output.open("x") as out:
        json.dump({"scope": "loopback SSH negative control", "test_server": asyncssh.__version__,
                   "registrations": 2, "distinct_boot_ids": 1, "refused_before_assignment": True,
                   "published": False}, out, indent=2)
        out.write("\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    with tempfile.TemporaryDirectory() as tmp:
        asyncio.run(check(Path(tmp), parser.parse_args().output))
