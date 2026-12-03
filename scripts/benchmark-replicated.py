"""Measure the Zeus CLI against a dedicated, running three-voter cluster."""

import argparse
import json
import math
import random
import subprocess
import sys
import time
from uuid import uuid4


def call(args, address, operation, *fields):
    result = subprocess.run(
        [args.binary, operation, address, args.ca, args.cert, args.key, *fields],
        capture_output=True,
        timeout=10,
        check=False,
    )
    if result.returncode:
        detail = result.stderr.decode(errors="replace").strip()
        raise RuntimeError(f"{operation} at {address} failed: {detail}")
    return result.stdout


def voter_metrics(args, address):
    return dict(
        line.split("=", 1)
        for line in call(args, address, "metrics").decode().splitlines()
    )


def metrics(args):
    return {
        address: voter_metrics(args, address)
        for address in args.voters
    }


def report(phase, samples):
    elapsed = sum(samples)
    ordered = sorted(samples)

    def percentile(fraction):
        return round(ordered[math.ceil(fraction * len(ordered)) - 1] * 1000, 3)

    print(json.dumps({
        "phase": phase,
        "operations": len(samples),
        "ops_per_second": round(len(samples) / elapsed, 2),
        "p50_ms": percentile(0.50),
        "p99_ms": percentile(0.99),
    }), flush=True)


def run(args):
    before = metrics(args)
    if {int(state["voter_id"]) for state in before.values()} != {1, 2, 3}:
        raise RuntimeError("provide the three distinct voter endpoints")
    leaders = [address for address, state in before.items() if state["role"] == "leader"]
    if len(leaders) != 1:
        raise RuntimeError("expected one elected leader")
    leader = leaders[0]
    if call(args, leader, "ready") != b"OK\n":
        raise RuntimeError("unexpected readiness response")
    if any(state["snapshot_limit_blocked"] != "0" for state in before.values()):
        raise RuntimeError("a voter is already over the snapshot limit")
    prefix = f"benchmark-{uuid4().hex}-"
    print(json.dumps({
        "leader": leader,
        "key_prefix": prefix,
        "keys": args.keys,
        "value_bytes": args.value_bytes,
        "operations_per_phase": args.operations,
        "before": before,
    }), flush=True)

    keys = [f"{prefix}{index:06d}" for index in range(args.keys)]
    values = {}
    sequence = 0
    rng = random.Random(0)

    def put(key):
        nonlocal sequence
        sequence += 1
        value = f"{sequence:016x}".ljust(args.value_bytes, "x")
        if call(args, leader, "put", str(sequence), key, value) != b"OK\n":
            raise RuntimeError("unexpected write response")
        values[key] = value

    def read(key):
        if call(args, leader, "get", key) != (values[key] + "\n").encode():
            raise RuntimeError(f"incorrect value for {key}")

    for key in keys:
        put(key)
    for phase in ("write", "read", "mixed"):
        samples = []
        for index in range(args.operations):
            key = rng.choice(keys)
            action = put if phase == "write" or (phase == "mixed" and index % 10 == 0) else read
            started = time.perf_counter()
            action(key)
            samples.append(time.perf_counter() - started)
        report(phase, samples)

    put(keys[0])
    acknowledged = time.perf_counter()
    leader_state = voter_metrics(args, leader)
    target = int(leader_state["applied_index"])
    while True:
        after = metrics(args)
        elapsed = time.perf_counter() - acknowledged
        if all(int(state["applied_index"]) >= target for state in after.values()):
            break
        if elapsed >= 30:
            raise RuntimeError(f"voters did not converge at applied index {target}: {after}")
        time.sleep(0.05)
    print(json.dumps({
        "final_applied_index": target,
        "healthy_convergence_ms": round(elapsed * 1000, 3),
        "after": after,
    }), flush=True)
    if any(state["snapshot_limit_blocked"] != "0" for state in after.values()):
        raise RuntimeError("snapshot limit reached during benchmark")
    if after[leader]["role"] != "leader" or after[leader]["term"] != before[leader]["term"]:
        raise RuntimeError("leadership changed during benchmark")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="zeus-node")
    parser.add_argument("--ca", required=True)
    parser.add_argument("--cert", required=True, help="fresh benchmark client certificate")
    parser.add_argument("--key", required=True)
    parser.add_argument("--keys", type=int, default=128)
    parser.add_argument("--value-bytes", type=int, default=4096)
    parser.add_argument("--operations", type=int, default=4096)
    parser.add_argument("voters", nargs=3, metavar="ADDRESS")
    args = parser.parse_args()
    if args.keys < 1 or args.operations < 1 or not 16 <= args.value_bytes <= 16384:
        parser.error("require positive key and operation counts and 16–16384 value bytes")
    if args.keys * (args.value_bytes + 256) > 8 * 1024 * 1024:
        parser.error("select a workload with at most 8 MiB of estimated live state")
    try:
        run(args)
    except (OSError, RuntimeError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
        sys.exit(str(error))


if __name__ == "__main__":
    main()
