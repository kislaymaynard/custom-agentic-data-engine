# Reproduce Sprint 3

[Findings and limitations](../../docs/sprint-3-results.md) · [Stable conditions](../../docs/sprint-3-plan.md) · [Inter-job changes](../../docs/sprint-3-reversal-plan.md) · [Within-job changes](../../docs/sprint-3-queue-plan.md)

## Offline replay

From the project root, prepare the locked environment with `uv sync --locked --extra validation --extra agentic`. The following checks use the files in the repository. They require no VMs, network access or inference after setup. The audits read archived sources as data. They validate the manifests and replay worker results, assignments and Delta reads. Run the command blocks in a shell with Bash or Zsh syntax.

```sh
set -eu
BASE=artifacts/empirical/sprint-3-guests-01
REV=artifacts/empirical/sprint-3-reversal-01
QUEUE=artifacts/empirical/sprint-3-queue-01
PY="$PWD/.venv/bin/python"
CHECK=$(mktemp -d /tmp/ae-check.XXXXXXXX)
for run in "$BASE" "$REV" "$QUEUE"
do
  (cd "$run" && shasum -a 256 -c export.sha256 > /dev/null)
  shasum -a 256 -c "$run/protocol.sha256"
done
shasum -a 256 -c "$BASE/advisor.sha256"
"$PY" -m experiments.placement_audit "$BASE" --output "$CHECK/base.json"
"$PY" -m experiments.reversal_audit "$REV" "$BASE" --output "$CHECK/reversal.json"
"$PY" -m experiments.queue_audit "$QUEUE" "$BASE" --output "$CHECK/queue.json"
cmp "$BASE/audit.json" "$CHECK/base.json"
cmp "$REV/audit.json" "$CHECK/reversal.json"
cmp "$QUEUE/audit.json" "$CHECK/queue.json"
echo "All audits matched in $CHECK"
```

The tests include adversarial controls. Run `"$PY" -m unittest discover -s tests -p test_placement.py -v` after the replay. For a full build comparison run `shasum -a 256 -c "$QUEUE/build.sha256"`. Current files may evolve after the study. Each guest source archive retains the exact version used for that sweep.

## New live trials

Use **Prepare** in [the disposable lab](lima-lab.md#prepare) through the registration step. Set `OUT="$PWD/artifacts/empirical/sprint-3-guests-new"` in that section. Stay in the same shell and skip its other experiments. Keep the VMs until all three exports are verified. The advisor expects an already running local Ollama service on loopback at port 11434 with the exact installed [model name and digest](../../experiments/placement_advisor.py). No model download is performed. Record cold or warm status with `OLLAMA_HOST=127.0.0.1:11434 ollama ps`. The original model was initially unloaded.

Install the custom experiment code into the existing isolated engine directory. The original experiment added the two follow-up modules after each earlier audit. This reproduction transfers all files at once, so a repeat will include the extra modules in the first archive.

```sh
set -eu
BASE="$OUT"
REV="$PWD/artifacts/empirical/sprint-3-reversal-new"
QUEUE="$PWD/artifacts/empirical/sprint-3-queue-new"
mkdir "$REV" "$QUEUE"
for run in "$REV" "$QUEUE"
do
  cp "$BASE/inventory.json" "$BASE/bindings.json" "$run/"
done
shasum -a 256 docs/sprint-3-plan.md > "$BASE/protocol.sha256"
shasum -a 256 docs/sprint-3-reversal-plan.md > "$REV/protocol.sha256"
shasum -a 256 docs/sprint-3-queue-plan.md > "$QUEUE/protocol.sha256"

placement_guest() {
  limactl shell --workdir /tmp coordinator -- sh -ec 'cd "$HOME/engine"; export PYTHONPATH=vendor; exec "$@"' sh "$@"
}

COPYFILE_DISABLE=1 tar czf "$VM/placement.tgz" agentic_engine/pilot*.py \
  agentic_engine/shuffle_verify.py agentic_engine/placement*.py custom_engine/{__init__,engine}.py \
  deploy/sprint1/inventory.py experiments/placement_{study,reversal,queue}.py
placement_guest tar --warning=no-unknown-keyword -xzf - < "$VM/placement.tgz"
placement_guest sh -ec 'sha256sum agentic_engine/*py custom_engine/*py deploy/sprint1/inventory.py experiments/*py' > "$VM/build.sha256"
shasum -a 256 -c "$VM/build.sha256"
for run in "$BASE" "$REV" "$QUEUE"
do
  cp "$VM/placement.tgz" "$run/guest-source.tgz"
  cp "$VM/build.sha256" "$run/build.sha256"
done

placement_export() {
  placement_guest sh -ec 'find "$1" -type f -print0 | sort -z | xargs -0 sha256sum' sh "$1" > "$2/export.sha256"
  placement_guest tar czf - "$1" > "$VM/$1.tgz"
  tar xzf "$VM/$1.tgz" -C "$2"
  (cd "$2" && shasum -a 256 -c export.sha256 > /dev/null)
}
```

### Freeze choices and execute the first sweep

```sh
placement_guest timeout 120s python3 -m experiments.placement_study cases --calibrate
placement_guest sh -ec 'tar czf - cases/*/calibration.json' > "$VM/observed.tgz"
mkdir "$VM/input"
tar xzf "$VM/observed.tgz" -C "$VM/input"
shasum -a 256 experiments/placement_advisor.py > "$BASE/advisor.sha256"
"$PY" -m experiments.placement_advisor "$VM/input/cases" "$BASE/decisions.json"
shasum -a 256 "$BASE/decisions.json" >> "$BASE/advisor.sha256"
placement_guest sh -ec 'set -C; cat > cases/decisions.json' < "$BASE/decisions.json"
```

The original experiment unloaded its own model before starting timers. If this lab loaded an otherwise idle instance, release it with `OLLAMA_HOST=127.0.0.1:11434 ollama stop llama2-uncensored:latest`. Leave any existing shared session alone and record its resource use.

```sh
placement_guest timeout 420s python3 -m experiments.placement_study cases > "$BASE/sweep.log"
placement_export cases "$BASE"
"$PY" -m experiments.placement_audit "$BASE" --output "$BASE/audit.json"
```

### Reuse the allocation and calibration

```sh
placement_guest timeout 420s python3 -m experiments.placement_reversal > "$REV/sweep.log"
placement_export reversal "$REV"
"$PY" -m experiments.reversal_audit "$REV" "$BASE" --output "$REV/audit.json"
placement_guest timeout 420s python3 -m experiments.placement_queue > "$QUEUE/sweep.log"
placement_export queue "$QUEUE"
"$PY" -m experiments.queue_audit "$QUEUE" "$BASE" --output "$QUEUE/audit.json"
```

Compare outcomes with the stated rules. Timings, choices, IDs and assignments can vary. If a command fails, preserve partial evidence and stderr before teardown. Use [Cleanup](lima-lab.md#cleanup), including **pilot-b** in the stop step. All three guests remain running until this point. Confirm the temporary Lima home before deleting lab resources.
