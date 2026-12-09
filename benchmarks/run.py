#!/usr/bin/env python3
"""Isolated Linux benchmark, standard library only. Never uses a production DB."""
import argparse
import concurrent.futures
import http.server
import json
import os
import pathlib
import platform
import socket
import sqlite3
import statistics
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
from contextlib import closing

TOKEN = "benchmark-admin-secret-123"
SECRET = "benchmark-source-secret-123"
ROOT = pathlib.Path(__file__).resolve().parents[1]


def percentile(values, p):
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[max(0, (len(ordered)*p+99)//100-1)], 3)


def sample(pid):
    stat = pathlib.Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    rss = int(stat[21]) * os.sysconf("SC_PAGE_SIZE")
    cpu = (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK")
    return time.monotonic(), rss, cpu


def summarize(samples):
    elapsed = samples[-1][0] - samples[0][0]
    return {"duration_s": round(elapsed, 3),
            "rss_mean_bytes": round(statistics.mean(s[1] for s in samples)),
            "rss_peak_bytes": max(s[1] for s in samples),
            "cpu_percent_one_core": round(100*(samples[-1][2]-samples[0][2])/max(elapsed, .001), 3)}


def request(base, path, body=None, headers=None):
    req = urllib.request.Request(base+path, data=body, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=10) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def wait_until(predicate, timeout):
    deadline = time.monotonic()+timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(.1)
    raise RuntimeError("benchmark timed out")


def run(args):
    if not pathlib.Path("/proc/self/stat").exists():
        raise RuntimeError("Linux /proc is required")
    binary = args.binary.resolve()
    if not binary.is_file():
        raise FileNotFoundError(binary)
    events = 0 if args.scenario == "idle" else args.events
    fanout = args.fanout if args.scenario == "fanout" else 1
    lock = threading.Lock()
    seen = set()
    attempts = 0
    failing = threading.Event()
    if args.scenario == "destination_failure":
        failing.set()

    class Sink(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            nonlocal attempts
            self.rfile.read(int(self.headers["Content-Length"]))
            with lock:
                attempts += 1
                fail = failing.is_set()
                if not fail:
                    seen.add(self.headers["Idempotency-Key"])
            self.send_response(503 if fail else 200)
            self.end_headers()

        def log_message(self, *_):
            pass

    sink = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Sink)
    thread = threading.Thread(target=sink.serve_forever, daemon=True)
    thread.start()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    base = f"http://127.0.0.1:{port}"
    origin = f"http://127.0.0.1:{sink.server_port}"
    with tempfile.TemporaryDirectory(prefix="hookflow-bench-") as tmp:
        root = pathlib.Path(tmp)
        db = root/"bench.db"
        cfg = root/"bench.toml"
        names = [f"sink{i}" for i in range(fanout)]
        config = f"""listen="127.0.0.1:{port}"
database="{db}"
admin_token_env="HF_ADMIN"
max_payload_bytes=65536
max_pending=100000
max_destination_pending=100000
max_source_events=100000
max_events=100000
retention_days=7
max_stored_bytes=134217728
max_database_bytes=536870912
workers={args.workers}
max_http_concurrency=64
requests_per_minute=6000
allowed_private_targets={{ "{origin}"=["127.0.0.1"] }}
[sources.bench]
kind="generic"
secret_env="HF_SECRET"
"""
        for name in names:
            config += f'\n[destinations.{name}]\nurl="{origin}/{name}"\nallow_http=true\nmax_attempts=5\n'
        config += '\n[[routes]]\nsource="bench"\nevent="*"\ndestinations='+json.dumps(names)+'\n'
        cfg.write_text(config)
        with (root/"server.log").open("w+") as log:
            proc = subprocess.Popen([str(binary), str(cfg)], stdout=log, stderr=log,
                                    env=dict(os.environ, HF_ADMIN=TOKEN, HF_SECRET=SECRET, RUST_LOG="warn"))
            stop = threading.Event()
            samples = []
            sampler = None
            try:
                def healthy():
                    if proc.poll() is not None:
                        raise RuntimeError("server exited during startup")
                    try:
                        return request(base, "/health")[0] == 200
                    except OSError:
                        return False
                wait_until(healthy, 15)
                def collect():
                    while not stop.is_set():
                        try:
                            samples.append(sample(proc.pid))
                        except (FileNotFoundError, ProcessLookupError):
                            return
                        stop.wait(.2)
                sampler = threading.Thread(target=collect, daemon=True)
                sampler.start()
                time.sleep(args.idle_seconds)
                idle = summarize(list(samples))
                start = time.monotonic()
                samples.clear()
                payload = json.dumps({"data": "x"*args.payload_bytes}, separators=(",", ":")).encode()
                def send(i):
                    began = time.monotonic()
                    status, _ = request(base, "/hooks/bench", payload,
                                        {"Authorization": "Bearer "+SECRET, "Content-Type": "application/json",
                                         "X-Event-ID": str(i), "X-Event-Type": "benchmark"})
                    return status, (time.monotonic()-began)*1000
                results = []
                if events:
                    if args.scenario == "steady":
                        for i in range(events):
                            time.sleep(max(0, start+i/args.rate-time.monotonic()))
                            results.append(send(i))
                    else:
                        with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as executor:
                            results = list(executor.map(send, range(events)))
                ingress_end = time.monotonic()
                accepted = sum(status == 202 for status, _ in results)
                if failing.is_set():
                    wait_until(lambda: attempts > 0, 15)
                    failing.clear()
                expected = accepted*fanout
                def completed():
                    with closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=2)) as conn:
                        return conn.execute("SELECT count(*) FROM deliveries WHERE state='delivered'").fetchone()[0]
                if expected:
                    wait_until(lambda: completed() == expected, args.timeout)
                elapsed = time.monotonic()-start
                stop.set()
                sampler.join()
                with closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
                    states = dict(conn.execute("SELECT state,count(*) FROM deliveries GROUP BY state"))
                latencies = [ms for status, ms in results if status == 202]
                report = {"scenario": args.scenario, "machine": platform.machine(), "platform": platform.platform(),
                          "binary_bytes": binary.stat().st_size, "workers": args.workers,
                          "events_requested": events, "events_accepted": accepted, "fanout": fanout,
                          "payload_bytes": len(payload), "concurrency": args.concurrency, "rate": args.rate,
                          "idle": idle, "load": summarize(samples) if len(samples)>1 else None,
                          "ingress_ms": {f"p{p}": percentile(latencies,p) for p in (50,95,99)},
                          "ingress_events_per_s": round(accepted/max(ingress_end-start,.001),3),
                          "delivery_per_s": round(states.get("delivered",0)/max(elapsed,.001),3),
                          "delivery_states": states, "unique_sink_deliveries": len(seen), "sink_attempts": attempts,
                          "http_statuses": {str(s):sum(x==s for x,_ in results) for s in sorted(set(s for s,_ in results))},
                          "storage_bytes": {suffix or "db": pathlib.Path(str(db)+suffix).stat().st_size
                                            if pathlib.Path(str(db)+suffix).exists() else 0 for suffix in ("","-wal","-shm")}}
                report["passed"] = accepted == events and states.get("delivered",0) == events*fanout and len(seen) == events*fanout
                return report
            finally:
                stop.set()
                if sampler:
                    sampler.join()
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()
                sink.shutdown()
                sink.server_close()
                thread.join()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=pathlib.Path, default=ROOT/"target/release/hookflow")
    p.add_argument("--scenario", choices=["idle","steady","burst","fanout","destination_failure"], default="steady")
    p.add_argument("--events", type=int, default=100)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--fanout", type=int, default=4)
    p.add_argument("--concurrency", type=int, default=8)
    p.add_argument("--rate", type=float, default=10)
    p.add_argument("--idle-seconds", type=float, default=35)
    p.add_argument("--payload-bytes", type=int, default=1024)
    p.add_argument("--timeout", type=float, default=120)
    p.add_argument("--output", type=pathlib.Path)
    a = p.parse_args()
    if not (1<=a.events<=5000 and 1<=a.workers<=8 and 1<=a.fanout<=16 and 1<=a.concurrency<=32
            and 0<a.rate<=100 and a.idle_seconds>=1 and 0<=a.payload_bytes<=60000 and a.timeout>0):
        p.error("invalid benchmark parameters")
    report = run(a)
    data = json.dumps(report, indent=2, sort_keys=True)
    print(data)
    if a.output:
        a.output.write_text(data+"\n")
    raise SystemExit(0 if report["passed"] else 1)


if __name__ == "__main__":
    main()
