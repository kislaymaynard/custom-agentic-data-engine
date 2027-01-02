"""Bind a new disposable Lima lab. Run once, from the Mac. No cloud API calls."""

import hashlib
import ipaddress
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys

from deploy.sprint1.inventory import ROLES


def shell(name, *args, data=None):
    return subprocess.check_output(["limactl", "shell", "--workdir", "/tmp", name, "--", *args],
                                   input=data, text=True, timeout=30).strip()


def configure(output):
    home = Path(os.environ["LIMA_HOME"]).resolve()
    if not (home.parent.name.startswith("ae-vm.") and home.name == "lima"):
        raise ValueError("require a new, isolated ae-vm.* lab")
    output.mkdir(parents=True, exist_ok=False)
    machines = {row["name"]: row for row in map(json.loads, subprocess.check_output(
        ["limactl", "list", "--json"], text=True).splitlines())}
    if set(machines) != set(ROLES):
        raise ValueError("expected exactly the three disposable lab guests")
    observed, bindings, config, keys = {}, [], [], []
    for name, role in ROLES.items():
        status = machines[name]
        if status["status"] != "Running" or status["vmType"] != "vz" or Path(status["dir"]) != home / name:
            raise ValueError("unexpected guest")
        network = status["network"][0]
        interface = "eth0" if network.get("lima") == "user-v2" else "lima0"
        addr = json.loads(shell(name, "ip", "-j", "addr", "show", "dev", interface))[0]
        ip = str(ipaddress.IPv4Address(next(item["local"] for item in addr["addr_info"]
                                           if item["family"] == "inet")))
        if interface == "lima0" and addr["address"] != network["macAddress"]:
            raise ValueError("hypervisor and guest NIC disagree")
        instance = hashlib.sha256((home / name / "vz-identifier").read_bytes()).hexdigest()
        observed[name] = {k: status[k] for k in ("status", "vmType", "arch", "cpus", "memory", "disk", "limaVersion")}
        observed[name].update(instance=instance, ip=ip, mac=addr["address"], interface=interface,
                              kernel=shell(name, "uname", "-r"),
                              boot=shell(name, "cat", "/proc/sys/kernel/random/boot_id"))
        for suffix, value in (("Address", ip), ("Instance", instance)):
            bindings.append({"OutputKey": role + suffix, "OutputValue": value})
        if name != "coordinator":
            login = shell(name, "id", "-un")
            key = shell(name, "cat", "/etc/ssh/ssh_host_ed25519_key.pub").split()[:2]
            keys.append(" ".join([ip, *key]))
            config.append(f"Host {name}\n  HostName {ip}\n  User {login}\n  IdentityFile ~/.ssh/pilot\n"
                          "  IdentitiesOnly yes\n  UserKnownHostsFile ~/.ssh/pilot_hosts\n  HostKeyAlgorithms ssh-ed25519\n")
    for field in ("ip", "boot", "instance", "mac"):
        if len({row[field] for row in observed.values()}) != 3:
            raise ValueError(f"duplicate {field}")
    (output / "inventory.json").write_text(json.dumps(observed, indent=2) + "\n")
    (output / "bindings.json").write_text(json.dumps(bindings, indent=2) + "\n")
    public = shell("coordinator", "sh", "-ec",
                   'umask 077; test ! -e ~/.ssh/pilot; ssh-keygen -q -t ed25519 -N "" -f ~/.ssh/pilot; cat ~/.ssh/pilot.pub')
    for worker in ("pilot-a", "pilot-b"):
        entry = 'restrict,from="' + observed["coordinator"]["ip"] + '" ' + public + "\n"
        shell(worker, "sh", "-ec", 'cat >> ~/.ssh/authorized_keys', data=entry)
    for path, content in ((".ssh/config", "\n".join(config)), (".ssh/pilot_hosts", "\n".join(keys)),
                          ("engine/bindings.json", json.dumps(bindings))):
        shell("coordinator", "sh", "-ec", f'umask 077; set -C; cat > "$HOME"/{shlex.quote(path)}',
              data=content + "\n")


if __name__ == "__main__":
    configure(Path(sys.argv[1]))
