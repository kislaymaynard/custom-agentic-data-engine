# Reproduce the Sprint 2 shuffle on three guests

Use the **Prepare** section of the [disposable Lima lab](lima-lab.md), including its prerequisites, private keys, fresh working directories and teardown rules. The VM configuration and authority are unchanged. Stop before the Sprint 1 healthy trial. There is no VM-loss injection here. The steps below use the corrected merger and repeat order. Run them in the same shell. The test generates data inside each worker and stores only summary tables, checksums and traces.

## Install the additional modules and pin the build

```sh
set -eu
COPYFILE_DISABLE=1 tar czf "$VM/shuffle.tgz" agentic_engine/pilot*.py agentic_engine/shuffle_verify.py \
  custom_engine/__init__.py custom_engine/engine.py deploy/sprint1/inventory.py experiments/shuffle_study.py
limactl shell --workdir /tmp coordinator -- sh -ec \
  'cd "$HOME/engine"; tar --warning=no-unknown-keyword -xzf -; sha256sum agentic_engine/*py custom_engine/*py deploy/sprint1/*py experiments/*py' \
  < "$VM/shuffle.tgz" > "$OUT/build.sha256"
shasum -a 256 -c "$OUT/build.sha256"
cp "$VM/shuffle.tgz" "$OUT/guest-source.tgz"
```

## Run and export

The pilot checks instance addresses, SSH registrations and NIC counters for each job. The recorded study also sampled TCP metadata for port 9443 on guest A, as in the earlier runbook. That sample can corroborate connectivity and does not measure aggregate throughput.

```sh
limactl shell --workdir /tmp coordinator -- sh -ec \
  'cd "$HOME/engine"; PYTHONPATH=vendor python3 -m experiments.shuffle_study cases-repeat bindings.json --reverse'
limactl shell --workdir /tmp coordinator -- sh -ec \
  'cd "$HOME/engine"; find cases-repeat -type f -print0 | sort -z | xargs -0 sha256sum' > "$OUT/export.sha256"
limactl shell --workdir /tmp coordinator -- sh -ec \
  'cd "$HOME/engine"; tar czf - cases-repeat' > "$VM/records.tgz"
tar xzf "$VM/records.tgz" -C "$OUT"
(cd "$OUT" && shasum -a 256 -c export.sha256)
"$PY" -m experiments.shuffle_audit "$OUT" --output "$OUT/audit.json"
```

Check the four profile comparisons and every output. Preserve stderr and partial evidence if any check fails. Follow the [cleanup section](lima-lab.md#cleanup) with **all three guests** in the stop command, including pilot-b. For the original trial order use `cases` in place of `cases-repeat` and omit `--reverse`. The [first build](../../artifacts/empirical/sprint-2-guests-01/guest-source.tgz) is archived separately because its final merge differed. Do not pool timings across builds.
