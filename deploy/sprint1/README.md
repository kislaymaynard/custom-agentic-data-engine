# Three-machine pilot runbook

**Prepared, unprovisioned.** [Sprint 1](../../docs/sprint-1-results.md) uses a coordinator and two isolated worker processes. This runbook moves those workers to separate Linux machines. AWS is an optional example. The following cloud commands are for a future approved session and can incur charges.

## Before allocating compute

Use three existing private hosts if possible. For AWS, the [CloudFormation template](cluster.yaml) requests three matching m6i.xlarge instances in one private subnet and a [rack spread placement group](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/placement-strategies.html). The coordinator accepts SSH from an existing management security group. Workers accept SSH from the coordinator group and TCP 9443 from the worker group. No instance needs a public address. The template leaves default outbound access in place. Use a subnet with the intended egress policy.

Confirm placement capacity, instance price, traffic, storage, encryption and logging costs in the selected account. Reserve up to six VM-hours for a two-hour shakedown plus ancillary costs. Arrange an independent stack deletion schedule and approved spending limit before launch. The guest shutdown timer depends on cloud-init and a successful shutdown command. Stopped resources can still incur costs. Keep credentials and host inventory outside the repository.

Use a trusted x86-64 Linux AMI with Python 3.12+ as python3, OpenSSL, OpenSSH, iproute2, cloud-init and uv. The coordinator needs the locked packages from a cache or approved mirror. Use a separate ephemeral worker key and verify the three SSH host keys from an independent source. Configure SSH aliases `pilot-a` and `pilot-b` on the coordinator to reach the corresponding private addresses. The runner uses [strict SSH host checks](https://man.openbsd.org/ssh_config), batch authentication and disabled agent forwarding. No private key goes into the template or evidence.

## Optional AWS setup from the management host

Choose a fresh stack name. Keep the stack ID and provider inventory for the run. The variables below refer to existing resources.

```sh
set -eu
aws cloudformation create-stack --stack-name "$STACK" \
  --template-body file://deploy/sprint1/cluster.yaml \
  --parameters "ParameterKey=Vpc,ParameterValue=$VPC" "ParameterKey=Subnet,ParameterValue=$SUBNET" \
  "ParameterKey=AdminSecurityGroup,ParameterValue=$ADMIN_SG" "ParameterKey=Image,ParameterValue=$AMI" \
  "ParameterKey=AdminKey,ParameterValue=$ADMIN_KEY" "ParameterKey=WorkerKey,ParameterValue=$WORKER_KEY"
aws cloudformation wait stack-create-complete --stack-name "$STACK"
aws cloudformation describe-stacks --stack-name "$STACK" --query 'Stacks[0].Outputs' --output json > stack-outputs.json
```

Retain the original provider export separately. Transfer the outputs and a source snapshot matching the study to the coordinator over a trusted channel. Confirm the shutdown schedule on every guest. The fixed worker code is sent by SSH during registration. Only the coordinator needs the project and Delta reader.

## Healthy exchange on the coordinator

Run in the project root. Set `RUN` to a fresh absolute directory outside the checkout and `STACK_OUTPUTS` to the saved export. The inventory joins EC2 IDs to live boot IDs, private addresses, interfaces and byte counters. Existing hosts can supply the same list of OutputKey and OutputValue pairs for the three roles, using Instance and Address suffixes.

```sh
set -eu
uv sync --locked --extra validation
mkdir "$RUN"
PY=.venv/bin/python
"$PY" deploy/sprint1/inventory.py "$STACK_OUTPUTS" "$RUN/before.json"
A=$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["pilot-a"]["ip"])' "$RUN/before.json")
"$PY" -m agentic_engine.pilot "$RUN/paired" --hosts pilot-a pilot-b \
  --address "$A" --port 9443 --size 1000000000 --seed 101 --lease-seconds 600
"$PY" deploy/sprint1/inventory.py "$STACK_OUTPUTS" "$RUN/after.json" \
  --before "$RUN/before.json" > "$RUN/nic-deltas.json"
"$PY" -m agentic_engine.pilot_verify "$RUN/paired" --inventory "$RUN/before.json"
"$PY" -m agentic_engine.pilot "$RUN/one" --workers 1 --hosts pilot-a \
  --address "$A" --port 9443 --size 1000000000 --seed 101 --lease-seconds 600
"$PY" -m agentic_engine.pilot_verify "$RUN/one"
"$PY" - "$RUN" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
def groups(name):
    return json.loads((root / name / "report.json").read_text())["groups"]
if groups("paired") != groups("one"):
    raise SystemExit("aggregate mismatch")
PY
```

Each run generates 62,500,000 signed integer pairs at the workers and sends aggregate partials only. The verifier independently regenerates the ranges. The declared volume is logical input. Keep the separate single-worker result. Confirm both directions against the application receipts and the network flow records for port 9443. NIC counters also include SSH and background traffic. A matching inventory alone cannot establish physical isolation. Record placement details, network counters and independent cloud evidence before advancing D1.

## Faults and teardown

Use fresh directories and the same workload. The `--fault worker-exit` switch exits a process after the first exchange frame. The `--fault delayed-result` switch holds a valid old response until ownership changes. Both retry the whole workload. Use the plain verifier for these single-worker recovery outputs. To test actual VM loss separately, arrange an approved interruption of one disposable worker during an active two-worker assignment, keep the cloud event record, and compare the surviving output with the single-worker baseline. Do not classify an SSH error as proof of a VM termination. The runner attempts one automatic reassignment for a single disconnected SSH session returning 255. Other failures can stop the job safely. Preserve the original trace before manual recovery.

For a coordinator process crash, rerun with the same directory, original SSH aliases and `--resume` on the same boot. A durable decision is replayed into the local sink. Without a decision, fresh work receives a higher epoch. Host loss, missing journal, changed executable or a failed disk require separate recovery research.

Archive the evidence and independent provider logs off the test machines. From the management host, delete **only the disposable stack created for this session** and confirm that its associated instances, volumes and network interfaces have been released. Retire the test credentials.

```sh
aws cloudformation delete-stack --stack-name "$STACK"
aws cloudformation wait stack-delete-complete --stack-name "$STACK"
```

## Local checks without a cloud account

```sh
uvx --from cfn-lint==1.64.0 --python .venv/bin/python cfn-lint deploy/sprint1/cluster.yaml
uv run --no-project --python .venv/bin/python --with asyncssh==2.26.0 python -m experiments.ssh_registration --output /tmp/pilot-ssh-new.json
```

The optional test isolates a fixed-command SSH server on loopback. Two sessions on the same boot must fail registration before any lease is issued. The mock inventory test covers host and counter mismatches. Neither check starts a VM.
