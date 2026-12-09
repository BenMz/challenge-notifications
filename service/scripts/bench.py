"""
Bench: run the eval scenarios end to end and print one table.

For each scenario it starts a fresh mock gateway (with the adversarial failure
profile when needed) and a fresh notifier on a temporary database, runs
eval/run.py, then lets the notifier settle and reads its /metrics.

The table puts the eval's scorecard next to what the eval cannot see:
  eval rate / dups : the eval's own numbers, 5s after the last submission
  settled rate     : the same delivery rate once pending Deliveries finish
  p95 notify->dlv  : notifier latency from acceptance to the gateway's 202
                     (the eval's latency is gateway-internal, always ~200ms)
  p95 notify->gw   : acceptance to the gateway's own delivered_at for the first
                     202 (it stamps delivery at arrival + 200ms, before its
                     random 0-4s response wait), so this is "delivered" as the
                     gateway records it
  order viol.      : per Device and Priority, pairs of consecutive delivered
                     Events that reached the gateway out of acceptance order
                     (must be 0; docs/adr/0005)
  strict viol.     : the same ignoring Priority: high Events overtaking
                     earlier normal ones, by design
  p95 high->gw     : p95 notify->gw for high Priority Events only
  late / expired / failed / no-device : from the notifier's /metrics

Usage (starts its own gateway on :9101 and notifier on :8091; both must be free):
    python3 service/scripts/bench.py [smoke baseline burst adversarial grader grader-adversarial]
  (default: the four eval scenarios; grader* replay the README's grading load)
"""

import argparse
import json
import math
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen

HERE = os.path.dirname(os.path.abspath(__file__))
SERVICE = os.path.dirname(HERE)
ROOT = os.path.dirname(SERVICE)

SCENARIOS = ["smoke", "baseline", "burst", "adversarial", "grader", "grader-adversarial"]
DEFAULT_SCENARIOS = SCENARIOS[:4]
PROFILES = {"adversarial": {"FAIL_5XX_RATE": "0.3", "DROP_RATE": "0.1"},
            "grader-adversarial": {"FAIL_5XX_RATE": "0.3", "DROP_RATE": "0.1"}}

# The README's grading run: 10,000 events across 500 users with 1-3 devices
# each, at variable rates including bursts. submit.py sends at one rate, so
# the run is a sequence of phases: (events, rps).
GRADER_PHASES = [(2000, 50), (1500, 300), (1500, 30), (2000, 200), (3000, 75)]
GRADER_USERS = 500


def http(method, url, timeout=5):
    with urlopen(Request(url, method=method), timeout=timeout) as resp:
        return json.loads(resp.read() or b"{}")


def wait_healthy(url, proc, what):
    deadline = time.time() + 15
    while time.time() < deadline:
        if proc.poll() is not None:
            sys.exit(f"{what} exited at startup (is the port already taken?)")
        try:
            http("GET", url, timeout=1)
            return
        except (URLError, OSError):
            time.sleep(0.1)
    proc.kill()
    sys.exit(f"{what} did not become healthy at {url}")


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def run_scenario(name, args, workdir):
    gw_port = urlparse(args.gateway).port or 80
    target = f"http://localhost:{args.port}"
    logs = open(os.path.join(workdir, f"{name}.log"), "ab")

    gw_env = dict(os.environ, PORT=str(gw_port), **PROFILES.get(name, {}))
    gw = subprocess.Popen([sys.executable, os.path.join(ROOT, "mock_gateway", "server.py")],
                          env=gw_env, stdout=logs, stderr=logs)
    notifier = None
    try:
        wait_healthy(args.gateway + "/_health", gw, "mock gateway")
        grader = name.startswith("grader")
        n_env = dict(os.environ, PORT=str(args.port), GATEWAY_URL=args.gateway,
                     PUBLIC_URL=target, AUTO_PROVISION_DEVICES="random" if grader else "one",
                     DB_PATH=os.path.join(workdir, f"{name}.db"))
        notifier = subprocess.Popen([args.binary], env=n_env, stdout=logs, stderr=logs)
        wait_healthy(target + "/healthz", notifier, "notifier")

        if grader:
            eval_rate, eval_dups = run_grader_phases(args.gateway, target, logs)
        else:
            out = subprocess.run(
                [sys.executable, os.path.join(ROOT, "eval", "run.py"), name, "--target", target],
                env=dict(os.environ, GATEWAY_URL=args.gateway),
                capture_output=True, text=True, check=False).stdout
            logs.write(out.encode())
            eval_rate = grab(out, "delivery_rate")
            eval_dups = grab(out, "duplicate_rate")

        deadline = time.time() + args.settle
        while time.time() < deadline:
            m = http("GET", target + "/metrics")
            if m["deliveries"].get("pending", 0) == 0:
                break
            time.sleep(1)
        m = http("GET", target + "/metrics")
        stats = http("GET", args.gateway + "/_stats")
        settled = settled_rate(stats)
    finally:
        if notifier:
            stop(notifier)
        stop(gw)
    db_path = os.path.join(workdir, f"{name}.db")
    rank = acceptance_rank(db_path)
    if not rank:
        sys.exit(f"{name}: no accepted events in the notifier database; cannot check order")
    prio = priorities(db_path)
    violations = order_violations(stats["attempts"], rank, prio)
    strict = order_violations(stats["attempts"], rank)
    accepted = accepted_at(db_path)
    gw_p95 = p95_to_gateway_delivery(stats["attempts"], accepted)
    gw_p95_high = p95_to_gateway_delivery(
        stats["attempts"], {e: t for e, t in accepted.items() if prio.get(e) == "high"})

    d = m["deliveries"]
    return {
        "scenario": name,
        "eval rate": eval_rate,
        "eval dups": eval_dups,
        "settled rate": f"{settled * 100:.2f}%",
        "order viol.": violations,
        "strict viol.": strict,
        "p95 notify->dlv": f"{m['latency_ms']['p95']} ms",
        "p95 notify->gw": f"{gw_p95} ms",
        "p95 high->gw": f"{gw_p95_high} ms",
        "late": m["late"],
        "expired": d.get("expired", 0),
        "failed": d.get("failed", 0),
        "no-device": m["events_without_deliveries"],
        "pending": d.get("pending", 0),
    }


def acceptance_rank(db_path):
    # The notifier's own acceptance order (docs/adr/0002), read after it stopped.
    with sqlite3.connect(f"file:{db_path}?mode=ro", uri=True) as db:
        return {eid: seq for eid, seq in db.execute("SELECT event_id, seq FROM events")}


def accepted_at(db_path):
    """event_id -> when the notifier accepted it, in epoch ms."""
    with sqlite3.connect(f"file:{db_path}?mode=ro", uri=True) as db:
        return dict(db.execute("SELECT event_id, accepted_at FROM events"))


def p95_to_gateway_delivery(attempts, accepted):
    """p95 of acceptance -> the gateway's delivered_at, per (Device, Event),
    using the first 202 (nearest rank, like the notifier's /metrics)."""
    first = {}
    for a in attempts:
        key = (a["token"], a["event_id"])
        if a["status"] == 202 and a["event_id"] in accepted and key not in first:
            first[key] = a["delivered_at"] * 1000 - accepted[a["event_id"]]
    if not first:
        return "?"
    lat = sorted(first.values())
    return round(lat[min(max(math.ceil(len(lat) * 0.95), 1), len(lat)) - 1])


def priorities(db_path):
    with sqlite3.connect(f"file:{db_path}?mode=ro", uri=True) as db:
        return dict(db.execute("SELECT event_id, priority FROM events"))


def order_violations(attempts, rank, priority=None):
    """Per Device, count consecutive pairs of delivered Events whose first
    202 reached the gateway in a different order than they were accepted.
    With priority (event_id -> priority), only Events of the same Priority are
    compared: the order the service promises (docs/adr/0005). Without it,
    every pair is: what a grader ignoring Priority would count."""
    first = {}  # (token, event_id) -> received_at of the first 202
    for a in attempts:
        key = (a["token"], a["event_id"])
        if a["status"] == 202 and a["event_id"] in rank and key not in first:
            first[key] = a["received_at"]
    by_token = {}
    for (token, eid), at in first.items():
        lane = (token, priority[eid]) if priority else token
        by_token.setdefault(lane, []).append((at, rank[eid]))
    count = 0
    for hits in by_token.values():
        ranks = [r for _, r in sorted(hits)]
        count += sum(1 for a, b in zip(ranks, ranks[1:]) if b < a)
    return count


def run_grader_phases(gateway, target, logs):
    """Submit the GRADER_PHASES back to back, then score like eval/run.py:
    5 s after the last submission."""
    http("POST", gateway + "/_reset")
    for events, rps in GRADER_PHASES:
        out = subprocess.run(
            [sys.executable, os.path.join(ROOT, "load_harness", "submit.py"), "--target", target,
             "--events", str(events), "--rps", str(rps), "--users", str(GRADER_USERS)],
            capture_output=True, text=True, check=False).stdout
        logs.write(out.encode())
    time.sleep(5)
    sc = eval_score(http("GET", gateway + "/_stats"))
    return f"{sc['delivery_rate'] * 100:.2f}%", f"{sc['duplicate_rate'] * 100:.2f}%"


def eval_score(stats):
    sys.path.insert(0, os.path.join(ROOT, "eval"))
    import run as evalrun  # noqa: E402
    return evalrun.score(stats)


def grab(text, key):
    for line in text.splitlines():
        parts = line.split()
        if parts and parts[0] == key:
            return parts[1]
    return "?"


def settled_rate(stats):
    # Same definition as eval/run.py: pairs with a 202 over pairs attempted.
    return eval_score(stats)["delivery_rate"]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("scenarios", nargs="*", default=DEFAULT_SCENARIOS, help=" ".join(SCENARIOS))
    # Its own port, so it never collides with a gateway you already run.
    p.add_argument("--gateway", default="http://localhost:9101")
    p.add_argument("--binary", default=os.path.join(SERVICE, "bin", "notifier"))
    p.add_argument("--port", type=int, default=8091)
    p.add_argument("--settle", type=float, default=60.0, help="max seconds to wait for pending to reach 0")
    args = p.parse_args()
    if unknown := set(args.scenarios) - set(SCENARIOS):
        p.error(f"unknown scenario(s): {sorted(unknown)}")

    workdir = tempfile.mkdtemp(prefix="bench-")
    print(f"logs and databases: {workdir}")
    rows = []
    for name in args.scenarios:
        print(f"running {name}...", flush=True)
        rows.append(run_scenario(name, args, workdir))

    cols = list(rows[0])
    widths = [max(len(c), *(len(str(r[c])) for r in rows)) for c in cols]
    print()
    print("  ".join(c.ljust(w) for c, w in zip(cols, widths)))
    print("  ".join("-" * w for w in widths))
    for r in rows:
        print("  ".join(str(r[c]).ljust(w) for c, w in zip(cols, widths)))


if __name__ == "__main__":
    main()
