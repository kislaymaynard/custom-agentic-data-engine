"""Join CloudFormation stack outputs to independently collected Linux boot and NIC observations."""

import argparse
import ipaddress
import json
from pathlib import Path
import shlex
import subprocess


ROLES = {"coordinator": "Coordinator", "pilot-a": "WorkerA", "pilot-b": "WorkerB"}
PROBE = """
from pathlib import Path
import json, subprocess, sys, shutil
if sys.version_info < (3,12) or not shutil.which('openssl'):
    raise RuntimeError("Python 3.12+ and openssl required")
data = json.loads(subprocess.check_output(['ip','-j','-4','address']))
matches = [r['ifname'] for r in data if any(a['local'] == sys.argv[1] for a in r['addr_info'])]
if len(matches) != 1:
    raise ValueError('instance address unavailable')
stats = Path('/sys/class/net') / matches[0] / 'statistics'
print(json.dumps(dict(boot=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
                      interface=matches[0], rx=int((stats/'rx_bytes').read_text()),
                      tx=int((stats/'tx_bytes').read_text()))))
"""


def inventory(outputs):
    mapping = {item["OutputKey"]: item["OutputValue"] for item in outputs}
    result = {}
    for host, role in ROLES.items():
        ip = str(ipaddress.IPv4Address(mapping[role + "Address"]))
        cmd = ["python3", "-I", "-c", PROBE, ip]
        if host != "coordinator":
            cmd = ["ssh", "-T", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes", "-oForwardAgent=no",
                   "-oClearAllForwardings=yes", "-oConnectTimeout=10", host, shlex.join(cmd)]
        measured = json.loads(subprocess.check_output(cmd, timeout=30))
        result[host] = dict(**measured, instance=mapping[role + "Instance"], ip=ip)
    for name in ("instance", "boot", "ip"):
        values = {v[name] for v in result.values()}
        if not all(values) or len(values) != 3:
            raise ValueError("missing or duplicate " + name)
    return result


def compare(before, after):
    counts = {}
    for host in ROLES:
        a, b = before[host], after[host]
        if any(a[k] != b[k] for k in ("ip", "instance", "boot", "interface")):
            raise ValueError("topology changed during healthy trial")
        delta = {k: b[k] - a[k] for k in ("rx", "tx")}
        if min(delta.values()) <= 0:
            raise ValueError("counters reset or no traffic observed")
        counts[host] = delta
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stack_outputs", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--before", type=Path)
    args = parser.parse_args()
    observed = inventory(json.loads(args.stack_outputs.read_text()))
    with args.out.open("x") as out:
        json.dump(observed, out, indent=2, sort_keys=True)
    if args.before:
        print(json.dumps(compare(json.loads(args.before.read_text()), observed), indent=2))
