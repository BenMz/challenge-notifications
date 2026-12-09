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
  late / expired / failed / no-device : from the notifier's /metrics

Ordering is not covered here; `make crash-test` checks it.

Usage (starts its own gateway on :9101 and notifier on :8091; both must be free):
    python3 service/scripts/bench.py [smoke baseline burst adversarial]
"""

import argparse
import json
import os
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

SCENARIOS = ["smoke", "baseline", "burst", "adversarial"]
PROFILES = {"adversarial": {"FAIL_5XX_RATE": "0.3", "DROP_RATE": "0.1"}}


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
        n_env = dict(os.environ, PORT=str(args.port), GATEWAY_URL=args.gateway,
                     PUBLIC_URL=target, AUTO_PROVISION_DEVICES="one",
                     DB_PATH=os.path.join(workdir, f"{name}.db"))
        notifier = subprocess.Popen([args.binary], env=n_env, stdout=logs, stderr=logs)
        wait_healthy(target + "/healthz", notifier, "notifier")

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
        settled = settled_rate(http("GET", args.gateway + "/_stats"))
    finally:
        if notifier:
            stop(notifier)
        stop(gw)

    d = m["deliveries"]
    return {
        "scenario": name,
        "eval rate": eval_rate,
        "eval dups": eval_dups,
        "settled rate": f"{settled * 100:.2f}%",
        "p95 notify->dlv": f"{m['latency_ms']['p95']} ms",
        "late": m["late"],
        "expired": d.get("expired", 0),
        "failed": d.get("failed", 0),
        "no-device": m["events_without_deliveries"],
        "pending": d.get("pending", 0),
    }


def grab(text, key):
    for line in text.splitlines():
        parts = line.split()
        if parts and parts[0] == key:
            return parts[1]
    return "?"


def settled_rate(stats):
    # Same definition as eval/run.py: pairs with a 202 over pairs attempted.
    sys.path.insert(0, os.path.join(ROOT, "eval"))
    import run as evalrun  # noqa: E402
    return evalrun.score(stats)["delivery_rate"]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("scenarios", nargs="*", default=SCENARIOS, help=" ".join(SCENARIOS))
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
