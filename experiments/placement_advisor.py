"""Host-only local advisor. Only numeric aggregate costs and the plan menu leave the supervisor."""

import argparse
import http.client
import json
from pathlib import Path
import time

from agentic_engine.pilot_verify import encode, require
from agentic_engine.placement import CASES, PLANS, profile, schedule, select

MODEL = "llama2-uncensored:latest"
DIGEST = "44040b9222331f7eacd27ec9254e42de585af28d2c5d1211cdaeb3ffa361fe3f"


def local(path, payload=None):
    connection = http.client.HTTPConnection("127.0.0.1", 11434, timeout=30)
    try:
        connection.request("GET" if payload is None else "POST", "/api/" + path,
                           None if payload is None else encode(payload), {"Content-Type": "application/json"})
        response = connection.getresponse()
        require(response.status == 200, f"local model HTTP {response.status}")
        return json.loads(response.read(1 << 20))
    finally:
        connection.close()


def request(case, frozen):
    summary = dict(frame_bytes=profile(case)["limit"], service_ns=frozen["rates_ns"],
                   worker_finish_ns=frozen["estimates_ns"])
    schema = dict(type="object", properties=dict(plan=dict(type="string", enum=list(PLANS))),
                  required=["plan"], additionalProperties=False)
    prompt = ("Select a parallel scan plan for two workers. Worker finish estimates include compute "
              "and transport. Both workers must finish. Choose the plan with the smallest maximum "
              "worker_finish_ns. Return only a JSON object with one field named plan. "
              + encode(summary).decode())
    return dict(model=MODEL, prompt=prompt, stream=False, format=schema, keep_alive="3m",
                options=dict(seed=101, temperature=0, num_ctx=2048, num_predict=25))


def parse(reply):
    if not isinstance(reply, dict) or reply.get("done") is not True or reply.get("model") != MODEL:
        return None
    try:
        return json.loads(reply.get("response", ""))
    except (ValueError, TypeError):
        return None


def advise(case, calibration):
    frozen = schedule(case, calibration["probes"])
    require(frozen == calibration["frozen"], "stale calibration")
    start = time.perf_counter_ns()
    body = request(case, frozen)
    try:
        reply = local("generate", body)
        reply.pop("context", None)
    except (ValueError, OSError, http.client.HTTPException) as error:
        reply = dict(error=type(error).__name__)
    proposed = parse(reply)
    elapsed = time.perf_counter_ns() - start
    choice, status = select(proposed, elapsed, frozen["minimum"])
    return dict(memory=frozen["memory"], request=body, digest=DIGEST, response=reply,
                elapsed_ns=elapsed, status=status, choice=choice)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cases", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    tags = local("tags")["models"]
    require(any(t["name"] == MODEL and t["digest"] == DIGEST for t in tags), "wrong local model")
    choices = {}
    for case in CASES:
        record = json.loads((args.cases / case / "calibration.json").read_text())
        result = advise(case, record)
        choices[case] = result
        print(case, result["status"], result["choice"], round(result["elapsed_ns"] / 1e6, 2), flush=True)
    with args.out.open("xb") as out:
        out.write(encode(choices) + b"\n")


if __name__ == "__main__":
    main()
