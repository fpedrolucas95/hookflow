"""P0 end-to-end regression against the release binary."""
import http.server
import json
import os
import pathlib
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
TOKEN = "isolation-admin-secret-12345"
SECRET = "isolation-source-secret-12345"
reject = threading.Event()
received = []
lock = threading.Lock()


class Sink(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        status = 400 if self.path == "/healthy" and reject.is_set() else 200
        with lock:
            received.append((self.path, self.headers["Idempotency-Key"], payload, status))
        self.send_response(status)
        self.end_headers()

    def log_message(self, *_):
        pass


def wait_for(fn, timeout=15):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            result = fn()
            if result:
                return result
        except OSError:
            pass
        time.sleep(.15)
    raise AssertionError("timed out")


def main():
    sink = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Sink)
    threading.Thread(target=sink.serve_forever, daemon=True).start()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    base = f"http://127.0.0.1:{port}"
    origin = f"http://127.0.0.1:{sink.server_port}"
    with tempfile.TemporaryDirectory() as tmp:
        cfg = pathlib.Path(tmp) / "test.toml"
        cfg.write_text(f'''
listen="127.0.0.1:{port}"
database="{tmp}/test.db"
admin_token_env="HF_ADMIN"
max_pending=10
max_destination_pending=1
max_events=100
max_payload_bytes=65536
retention_days=7
allowed_private_targets={{ "{origin}"=["127.0.0.1"] }}
[sources.test]
kind="generic"
secret_env="HF_SECRET"
[sources.only]
kind="generic"
secret_env="HF_SECRET"
[destinations.healthy]
url="{origin}/healthy"
allow_http=true
max_attempts=3
[destinations.blocked]
url="{origin}/blocked"
allow_http=true
max_attempts=3
[[routes]]
source="test"
event="*"
destinations=["healthy","blocked"]
[[routes]]
source="only"
event="*"
destinations=["healthy"]
''')
        binary = os.environ.get("HOOKFLOW_BIN", str(ROOT / "target/release/hookflow"))
        env = dict(os.environ, HF_ADMIN=TOKEN, HF_SECRET=SECRET)
        proc = None

        def request(path, body=None, source=False, headers=None):
            h = {"Authorization": "Bearer " + (SECRET if source else TOKEN), **(headers or {})}
            data = None
            if body is not None:
                data = json.dumps(body).encode()
                h["Content-Type"] = "application/json"
            req = urllib.request.Request(base+path, data=data, headers=h,
                                         method="POST" if data is not None or path.endswith("/redeliver") or path.endswith("/discard") else "GET")
            try:
                with urllib.request.urlopen(req, timeout=3) as response:
                    return response.status, json.load(response)
            except urllib.error.HTTPError as exc:
                return exc.code, json.load(exc)

        def start():
            nonlocal proc
            proc = subprocess.Popen([binary, str(cfg)], env=env)
            wait_for(lambda: request("/health")[0] == 200)

        def stop():
            if proc is not None and proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()

        def submit(source, ident):
            status, result = request("/hooks/"+source, {"id": ident}, True,
                                     {"X-Event-ID": ident, "X-Event-Type": "test"})
            assert status == 202, (status, result)
            return result["id"]

        def deliveries(event):
            return [d for d in request("/admin/deliveries")[1]["deliveries"] if d["event_id"] == event]

        def delivery(event, dest, state):
            return next((d for d in deliveries(event) if d["destination"] == dest and d["state"] == state), None)

        try:
            start()
            assert request("/admin/destination-control/blocked", {"paused": True})[0] == 200
            first = submit("test", "first")
            wait_for(lambda: delivery(first, "blocked", "pending"))
            wait_for(lambda: delivery(first, "healthy", "delivered"))
            reject.set()
            second = submit("test", "second")
            dead = wait_for(lambda: delivery(second, "healthy", "dead"))
            assert not any(d["destination"] == "blocked" for d in deliveries(second))
            wait_for(lambda: any(e["id"] == second and e["state"] == "pending" and e["next_at"] > 0
                                 for e in request("/admin/inbox")[1]["items"]))
            # Removing the DLQ row must not erase the original admission receipt.
            assert request("/admin/dlq/"+dead["id"]+"/discard")[0] == 200
            reject.clear()
            stop()
            start()
            assert request("/admin/destination-control/blocked", {"paused": False})[0] == 200
            wait_for(lambda: delivery(second, "blocked", "delivered"), timeout=65)
            assert not any(d["destination"] == "healthy" for d in deliveries(second))
            with lock:
                assert len([r for r in received if r[0] == "/healthy" and r[2]["id"] == "second"]) == 1
            # A retained dead letter must not fill the active quota.
            reject.set()
            third = submit("only", "third")
            old = wait_for(lambda: delivery(third, "healthy", "dead"))
            reject.clear()
            fourth = submit("only", "fourth")
            wait_for(lambda: delivery(fourth, "healthy", "delivered"))
            status, result = request("/admin/deliveries/"+old["id"]+"/redeliver")
            assert status == 202 and result["recovered"] and result["id"] == old["id"]
            recovered = wait_for(lambda: delivery(third, "healthy", "delivered"))
            assert recovered["id"] == old["id"] and len(deliveries(third)) == 1
            history = request("/admin/deliveries/"+old["id"]+"/attempts")[1]["attempts"]
            assert any(a["outcome"] == "manual DLQ recovery" for a in history)
            print("P0 isolation and DLQ recovery passed")
        finally:
            stop()
            sink.shutdown()
            sink.server_close()


if __name__ == "__main__":
    main()
