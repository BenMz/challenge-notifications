"""
Crash test: README requirement 5, end to end.

Runs the real notifier against the real mock gateway, submits Events one at a
time (so acceptance order is known), kill -9s the notifier mid-run, restarts it
on the same database, then checks every Event that got a 2xx:

  missing     : accepted but never delivered to its (non-expired) Device  -> FAIL
  out of order: a Device received a Recipient's Events of one Priority
                out of order (high may overtake normal, docs/adr/0005)   -> FAIL
  duplicates  : delivered more than once                                  -> reported

Duplicates across a kill -9 are possible by design (docs/adr/0001): anything
that was in flight is re-sent, because there is no way to know whether it landed.

Like a real upstream, a /notify that fails (the service is down) is retried
with the same event_id until it is accepted.

Usage (gateway already running):
    python3 scripts/crash_test.py --gateway http://localhost:9000
"""

import argparse
import json
import os
import random
import signal
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import URLError, HTTPError
from urllib.request import Request, urlopen

HERE = os.path.dirname(os.path.abspath(__file__))
SERVICE = os.path.dirname(HERE)


def http(method, url, body=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    req = Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read() or b"{}")


def start_notifier(binary, port, gateway, db_path, log_file):
    env = dict(os.environ, PORT=str(port), GATEWAY_URL=gateway, DB_PATH=db_path,
               AUTO_PROVISION_DEVICES="one")
    proc = subprocess.Popen([binary], env=env, stdout=log_file, stderr=log_file)
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            if http("GET", f"http://localhost:{port}/healthz", timeout=1)[0] == 200:
                return proc
        except (URLError, OSError):
            time.sleep(0.05)
    proc.kill()
    sys.exit("notifier did not become healthy")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--gateway", default="http://localhost:9000")
    p.add_argument("--binary", default=os.path.join(SERVICE, "bin", "notifier"))
    p.add_argument("--port", type=int, default=8090)
    p.add_argument("--events", type=int, default=1000)
    p.add_argument("--users", type=int, default=200)
    p.add_argument("--rps", type=int, default=50)
    p.add_argument("--kill-after", type=float, default=6.0, help="seconds into the run")
    p.add_argument("--settle", type=float, default=60.0, help="max seconds to wait for delivery")
    args = p.parse_args()

    target = f"http://localhost:{args.port}"
    http("POST", args.gateway + "/_reset")
    workdir = tempfile.mkdtemp(prefix="crash-test-")
    db_path = os.path.join(workdir, "notifier.db")
    log_path = os.path.join(workdir, "notifier.log")
    log_file = open(log_path, "ab")
    print(f"workdir: {workdir}")

    state = {"proc": start_notifier(args.binary, args.port, args.gateway, db_path, log_file)}
    accepted = []  # event_ids in acceptance order
    owner = {}     # event_id -> user
    prio = {}      # event_id -> priority
    retries = 0

    def submit_all():
        nonlocal retries
        for i in range(args.events):
            user = f"user_{random.randint(1, args.users):04d}"
            ev = {"event_id": f"evt_crash_{i:05d}", "recipient_user_id": user,
                  "title": "crash test", "body": "", "occurred_at": "",
                  "priority": "high" if random.random() < 0.05 else "normal"}
            while True:
                try:
                    if http("POST", target + "/notify", ev, timeout=5)[0] // 100 == 2:
                        break
                except (URLError, HTTPError, OSError):
                    pass
                retries += 1
                time.sleep(0.05)
            accepted.append(ev["event_id"])
            owner[ev["event_id"]] = user
            prio[ev["event_id"]] = ev["priority"]
            time.sleep(1 / args.rps)

    submitter = threading.Thread(target=submit_all)
    submitter.start()

    time.sleep(args.kill_after)
    pid = state["proc"].pid
    os.kill(pid, signal.SIGKILL)
    state["proc"].wait()
    print(f"kill -9 {pid} after {args.kill_after}s with {len(accepted)} events accepted")
    state["proc"] = start_notifier(args.binary, args.port, args.gateway, db_path, log_file)
    print("restarted on the same database")

    submitter.join()
    print(f"submitted {len(accepted)} events ({retries} /notify retries while down)")

    # Wait until every accepted Event is delivered or its Device expired.
    deadline = time.time() + args.settle
    while True:
        stats = http("GET", args.gateway + "/_stats")[1]
        expired = set(stats["expired_tokens"])
        delivered = {}
        for a in stats["attempts"]:
            if a["status"] == 202:
                delivered.setdefault(a["event_id"], []).append(a)
        missing = [e for e in accepted
                   if e not in delivered and f"auto_{owner[e]}" not in expired]
        if not missing or time.time() > deadline:
            break
        time.sleep(1)

    duplicates = {e: len(v) for e, v in delivered.items() if len(v) > 1}

    # Order: per Device and Priority, the received order of delivered Events
    # must follow acceptance order (high may overtake normal: docs/adr/0005).
    rank = {e: i for i, e in enumerate(accepted)}
    by_token = {}
    for e, hits in delivered.items():
        if e in rank:
            by_token.setdefault((hits[0]["token"], prio[e]), []).append((hits[0]["received_at"], rank[e]))
    order_violations = 0
    for hits in by_token.values():
        ranks = [r for _, r in sorted(hits)]
        order_violations += sum(1 for a, b in zip(ranks, ranks[1:]) if b < a)

    metrics = http("GET", target + "/metrics")[1]
    state["proc"].send_signal(signal.SIGTERM)
    state["proc"].wait(timeout=10)

    print("\n=== crash test ===")
    print(f"  accepted events          {len(accepted)}")
    print(f"  delivered events         {len(delivered)}")
    print(f"  expired devices          {len(expired)}")
    print(f"  missing                  {len(missing)}")
    print(f"  duplicates               {len(duplicates)}")
    print(f"  order violations         {order_violations}")
    print(f"  notify->delivered p50/p95/p99 ms  "
          f"{metrics['latency_ms']['p50']} / {metrics['latency_ms']['p95']} / {metrics['latency_ms']['p99']}")
    print(f"  late (>5s)               {metrics['late']}")
    print(f"  notifier log             {log_path}")
    if missing:
        print(f"  first missing: {missing[:5]}")
    if missing or order_violations:
        print("FAIL")
        sys.exit(1)
    print("PASS" + (" (with duplicates from in-flight re-sends, see docs/adr/0001)" if duplicates else ""))


if __name__ == "__main__":
    main()
