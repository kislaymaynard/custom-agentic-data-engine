# Reproduce the one-host guest trial

This is the [three-guest study](../../docs/sprint-1-vm-results.md). It needs an Apple Silicon Mac with virtualization, uv, Python 3.12, Lima 2.3.2 and room for three temporary two-vCPU, 2 GiB guests. The guest image is pinned in [lima.yaml](lima.yaml). The [user-v2 network](https://lima-vm.io/docs/config/network/user-v2/) carries guest-to-guest traffic. The guest disks have no shared project mount. The coordinator receives the source bundle and locked Linux packages. Neither remote worker receives a checkout or access to the coordinator's disk.

Run these steps in a fresh shell from the project root. The checks require an isolated temporary Lima home and new VM identities. Never use an existing Lima home for this procedure. Keep the same shell variables throughout. Save evidence outside the temporary directory. If a step fails, stop the study and follow the cleanup section.

## Prepare

```sh
set -eu
VM=$(mktemp -d /tmp/ae-vm.XXXXXXXX)
export VM LIMA_HOME="$VM/lima"
OUT="$PWD/artifacts/empirical/sprint-1-guests-new"
uv sync --locked --extra validation --extra agentic
PY="$PWD/.venv/bin/python"
limactl validate deploy/sprint1/lima.yaml
for guest in pilot-a pilot-b coordinator
do
  limactl start --tty=false --name="$guest" deploy/sprint1/lima.yaml
done

mkdir -p "$VM/bundle/agentic_engine" "$VM/bundle/custom_engine" "$VM/bundle/deploy/sprint1"
cp agentic_engine/pilot*.py "$VM/bundle/agentic_engine/"
cp custom_engine/__init__.py custom_engine/engine.py "$VM/bundle/custom_engine/"
cp deploy/sprint1/inventory.py deploy/sprint1/guest_trial.py "$VM/bundle/deploy/sprint1/"
uv export --frozen --extra validation --no-dev --no-emit-project -o "$VM/requirements.txt" >/dev/null
uv pip install --target "$VM/bundle/vendor" --only-binary :all: --python-platform aarch64-manylinux_2_39 \
  --python-version 3.12 --require-hashes -r "$VM/requirements.txt"
COPYFILE_DISABLE=1 tar -czf "$VM/bundle.tgz" -C "$VM/bundle" .
limactl shell --workdir /tmp coordinator -- sh -ec \
  'umask 077; mkdir "$HOME/engine"; cd "$HOME/engine"; tar --warning=no-unknown-keyword -xzf -' < "$VM/bundle.tgz"
"$PY" -m deploy.sprint1.lima_setup "$OUT"
```

The setup helper binds each private IP to the guest boot ID and a hash of the hypervisor's VZ identifier. It installs the coordinator's new public key with a source address restriction in the disposable workers and pins the host keys obtained through the lab management channel. The coordinator retains the private key only on its own temporary guest disk.

## Qualify healthy execution

```sh
limactl shell --workdir /tmp coordinator -- sh -ec \
  'cd "$HOME/engine"; PYTHONPATH=vendor python3 -m deploy.sprint1.guest_trial followup smoke bindings.json'
limactl shell --workdir /tmp coordinator -- sh -ec \
  'cd "$HOME/engine"; PYTHONPATH=vendor python3 -m deploy.sprint1.guest_trial followup one bindings.json'
worker_a=$("$PY" -c 'import json,sys;print(json.load(open(sys.argv[1]))["pilot-a"]["ip"])' "$OUT/inventory.json")
worker_b=$("$PY" -c 'import json,sys;print(json.load(open(sys.argv[1]))["pilot-b"]["ip"])' "$OUT/inventory.json")
limactl shell --workdir /tmp pilot-a -- sudo -n timeout 160 tcpdump -c 14 -i eth0 -n -tt -q -l \
  "tcp port 9443 and host $worker_a and host $worker_b" > "$OUT/paired-tcp.txt" 2> "$OUT/paired-capture.log" &
observer=$!
limactl shell --workdir /tmp coordinator -- sh -ec \
  'cd "$HOME/engine"; PYTHONPATH=vendor python3 -m deploy.sprint1.guest_trial followup paired bindings.json'
wait "$observer"
```

The packet sample records metadata for the test workers on port 9443 inside guest A. The capture includes TLS setup and only a prefix of the exchange. Check that both directions appear. Verify the healthy trial before deliberately stopping B.

## Fail one guest and independently read back the outputs

The next command **force-stops only the lab's pilot-b VM** during a new job. It refuses a mismatched home, VM identity, inventory, boot, session or inactive worker. The coordinator and A must stay up until export completes.

```sh
"$PY" -m deploy.sprint1.lima_loss "$OUT" --stop-disposable-pilot-b
limactl shell --workdir /tmp coordinator -- sh -ec \
  'cd "$HOME/engine"; find followup -type f -print0 | sort -z | xargs -0 sha256sum' > "$OUT/export.sha256"
limactl shell --workdir /tmp coordinator -- sh -ec \
  'cd "$HOME/engine"; tar czf - followup' > "$VM/results.tgz"
tar xzf "$VM/results.tgz" -C "$OUT"
(cd "$OUT" && shasum -a 256 -c export.sha256)
"$PY" -m experiments.guest_audit "$OUT" --output "$OUT/audit.json"
```

The Mac audit replays all sources and queries the copied tables. It can take a minute. A mismatch or missing trace invalidates the corresponding claim. The original run copied the healthy directories ahead of the loss trial and then the remaining directory. The coordinator checksum list covers both transfers.

## Cleanup

Confirm the three names and temporary home in `limactl list`. Only stop and delete these newly created lab guests. If execution stopped early, include any remaining active lab guest in the stop step. Delete the scratch directory after checking the outputs. Lima can retain an image cache outside that directory.

```sh
test "$LIMA_HOME" = "$VM/lima"
case "$VM" in /tmp/ae-vm.????????) ;; *) exit 1 ;; esac
limactl list
limactl stop pilot-a coordinator
limactl delete --tty=false pilot-b pilot-a coordinator
test -z "$(limactl list --json)"
rm -r -- "$VM"
unset LIMA_HOME VM
```
