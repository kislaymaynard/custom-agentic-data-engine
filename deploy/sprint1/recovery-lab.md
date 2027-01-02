# Reproduce the Sprint 4 shard recovery experiment

[Findings](../../docs/sprint-4-results.md) · [Original protocol](../../docs/sprint-4-plan.md) · [Disconnect addendum](../../docs/sprint-4-disconnect-plan.md) · [Observer repeat](../../docs/sprint-4-observer-plan.md)

## Recheck the existing results

Use Python 3.12 and `uv sync --locked --extra validation --extra agentic` at the repository root. With dependencies installed, the following replay uses local files. It requires no network, cloud account, model or VMs. The build manifests compare source files with the measured versions. The audit also checks the archived guest sources, the entire export and the output tables.

```sh
set -eu
PY="$PWD/.venv/bin/python"
A=artifacts/empirical/sprint-4-guests-01
B=artifacts/empirical/sprint-4-guests-02
CHECK=$(mktemp -d /tmp/ae-recovery.XXXXXXXX)
for run in "$A" "$B"
do
  (cd "$run" && shasum -a 256 -c export.sha256 > /dev/null)
  shasum -a 256 -c "$run/protocol.sha256"
  shasum -a 256 -c "$run/build.sha256" > /dev/null
done
shasum -a 256 -c "$A/addendum.sha256"
"$PY" -m experiments.shard_audit "$A" --output "$CHECK/first.json"
"$PY" -m experiments.shard_audit "$B" --observed --output "$CHECK/observed.json"
cmp "$A/audit.json" "$CHECK/first.json"
cmp "$B/audit.json" "$CHECK/observed.json"
echo "Both audits matched in $CHECK"
```

Use `"$PY" -m unittest discover -s tests -p test_shard_recovery.py -v` to run the negative controls. The recorded run includes three short frames in each sweep. That count can change on new runs. Read each repeat's per-launch files and inspect any additional errors.

## Launch a separate experiment

Use the **Prepare** section of the [disposable Lima lab](lima-lab.md#prepare) through registration. Set `OUT="$PWD/artifacts/empirical/sprint-4-guests-new"` in that block. Do not run the older experiments. Keep the same Bash or Zsh shell and the fresh lab variables. This deliberately terminates only the newly created test coordinator and worker processes within the lab VMs. The workers are addressed by the pinned SSH aliases. No session should run against an existing cluster.

```sh
set -eu
A="$OUT"
B="$PWD/artifacts/empirical/sprint-4-repeat-new"
mkdir "$B"
cp "$A/bindings.json" "$A/inventory.json" "$B/"
shasum -a 256 docs/sprint-4-plan.md > "$A/protocol.sha256"
shasum -a 256 docs/sprint-4-disconnect-plan.md > "$A/addendum.sha256"
shasum -a 256 docs/sprint-4-observer-plan.md > "$B/protocol.sha256"

recovery_guest() {
  limactl shell --workdir /tmp coordinator -- sh -ec 'cd "$HOME/engine"; export PYTHONPATH=vendor; exec "$@"' sh "$@"
}

recovery_install() {
  COPYFILE_DISABLE=1 tar czf "$1/guest-source.tgz" agentic_engine/pilot*.py \
    agentic_engine/shuffle_verify.py agentic_engine/placement{,_worker}.py agentic_engine/shard_ledger.py \
    custom_engine/{__init__,engine}.py deploy/sprint1/inventory.py experiments/{placement_study,shard_recovery}.py \
    "${@:2}"
  recovery_guest tar --warning=no-unknown-keyword -xzf - < "$1/guest-source.tgz"
  recovery_guest sh -ec 'sha256sum agentic_engine/*py custom_engine/*py deploy/sprint1/inventory.py experiments/*py' > "$1/build.sha256"
  shasum -a 256 -c "$1/build.sha256"
}

recovery_export() {
  recovery_guest sh -ec 'cd "$1"; find recovery -type f -print0 | sort -z | xargs -0 sha256sum' sh "$1" > "$2/export.sha256"
  recovery_guest sh -ec 'cd "$1"; tar czf - recovery' sh "$1" > "$VM/results.tgz"
  tar xzf "$VM/results.tgz" -C "$2"
  (cd "$2" && shasum -a 256 -c export.sha256 > /dev/null)
}

recovery_install "$A"
recovery_guest timeout 420s python3 -m experiments.shard_recovery > "$A/sweep.log" 2> "$A/stderr.log"
recovery_export . "$A"
"$PY" -m experiments.shard_audit "$A" --output "$A/audit.json"

recovery_install "$B" experiments/shard_observe.py
recovery_guest timeout 420s python3 -m experiments.shard_observe > "$B/sweep.log" 2> "$B/stderr.log"
recovery_export repeat "$B"
"$PY" -m experiments.shard_audit "$B" --observed --output "$B/audit.json"
```

The second supervisor reads each interrupted table before relaunch and captures separate stderr logs. Preserve the first sweep even if a repeat fails. Inspect the audit, stderr and all partial directories before discarding guest disks. Use the [cleanup procedure](lima-lab.md#cleanup) for this isolated lab, adding **pilot-b** to the stop command. The experiment leaves all three VMs running until cleanup.
