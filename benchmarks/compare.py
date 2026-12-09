#!/usr/bin/env python3
"""Compare like-for-like HookFlow benchmark reports."""
import argparse
import json
import pathlib


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("baseline", type=pathlib.Path)
    p.add_argument("candidate", type=pathlib.Path)
    a = p.parse_args()
    old, new = (json.loads(x.read_text()) for x in (a.baseline, a.candidate))
    fields = ("scenario", "machine", "platform", "workers", "events_requested",
              "fanout", "payload_bytes", "concurrency", "rate")
    differences = [k for k in fields if old.get(k) != new.get(k)]
    if differences:
        p.error("incompatible benchmark parameters: "+", ".join(differences))
    if not old["passed"] or not new["passed"]:
        p.error("both benchmarks must pass delivery integrity checks")
    paths = ["binary_bytes", "idle.rss_mean_bytes", "idle.rss_peak_bytes",
             "idle.cpu_percent_one_core", "load.rss_peak_bytes",
             "load.cpu_percent_one_core", "ingress_ms.p50", "ingress_ms.p95",
             "ingress_ms.p99", "ingress_events_per_s", "delivery_per_s"]
    def get(data, path):
        for key in path.split("."):
            if data is None:
                return None
            data = data.get(key)
        return data
    rows = {}
    for path in paths:
        before, after = get(old,path), get(new,path)
        rows[path] = {"baseline": before, "candidate": after,
                      "change_percent": round(100*(after-before)/before,3)
                      if before not in (None,0) and after is not None else None}
    print(json.dumps(rows, indent=2))


if __name__ == "__main__":
    main()
