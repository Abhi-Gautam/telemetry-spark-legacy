#!/usr/bin/env python3
"""Mock OTA consumer for staging. Reads the latest run of a job from Spark and Rust topics and serves, per
synthetic cohort, the records of the ONE source that the route config names as authoritative.

routes.json: {"job": "m01", "cohorts": {"canary-a": {"vehicles": [...], "source": "spark"},
                                         "default": {"source": "spark"}}}
Every vehicle belongs to exactly one cohort, and every cohort has exactly one source.
GET /status returns the current routing and served records. Synthetic data only.
"""
import http.server, json, os, threading, time
from confluent_kafka import Consumer, TopicPartition

BOOTSTRAP = os.environ.get("BOOTSTRAP", "kafka:9092")
ROUTES = os.environ.get("ROUTES", "/config/routes.json")
TOPICS = {"spark": os.environ.get("SPARK_PREFIX", "spark.out."), "rust": os.environ.get("RUST_PREFIX", "rust.shadow.")}
STATE = {}


def latest_run(topic):
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"mock-{time.time()}", "enable.auto.commit": False})
    try:
        md = c.list_topics(topic, timeout=5).topics.get(topic)
        if md is None or md.error:
            return None, []
        runs = {}
        for p in md.partitions:
            lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=5)
            if hi <= lo:
                continue
            c.assign([TopicPartition(topic, p, lo)])
            while True:
                m = c.poll(2)
                if m is None or m.error():
                    break
                env = json.loads(m.value())
                runs.setdefault(env["run_id"], {"offset": m.offset(), "records": []})["records"].append(env["record"])
                runs[env["run_id"]]["offset"] = max(runs[env["run_id"]]["offset"], m.offset())
                if m.offset() >= hi - 1:
                    break
        if not runs:
            return None, []
        run = max(runs, key=lambda r: runs[r]["offset"])
        return run, runs[run]["records"]
    finally:
        c.close()


def refresh():
    cfg = json.load(open(ROUTES))
    job = cfg["job"]
    sources = {s: latest_run(TOPICS[s] + job) for s in TOPICS}
    explicit = {v: name for name, c in cfg["cohorts"].items() for v in c.get("vehicles", [])}
    if len(explicit) != sum(len(c.get("vehicles", [])) for c in cfg["cohorts"].values()):
        raise ValueError("a vehicle is assigned to more than one cohort")
    served, cohorts = [], {}
    vehicles = {r["vehicle_id"] for _, recs in sources.values() for r in recs}
    for v in sorted(vehicles):
        cohort = explicit.get(v, "default")
        src = cfg["cohorts"][cohort]["source"]
        cohorts.setdefault(cohort, {"source": src, "vehicles": []})["vehicles"].append(v)
        served += [dict(r, served_from=src, cohort=cohort) for r in sources[src][1] if r["vehicle_id"] == v]
    STATE.update(job=job, updated=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), cohorts=cohorts,
                 runs={s: sources[s][0] for s in sources}, served=served)
    print(json.dumps({"job": job, "routes": {k: c["source"] for k, c in cohorts.items()},
                      "runs": STATE["runs"], "served": len(served)}), flush=True)


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps(STATE, indent=2).encode()
        self.send_response(200); self.send_header("Content-Type", "application/json"); self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


def loop():
    while True:
        try:
            refresh()
        except Exception as e:  # keep serving the last good state
            print(json.dumps({"error": str(e)}), flush=True)
        time.sleep(int(os.environ.get("INTERVAL_S", "5")))


if __name__ == "__main__":
    threading.Thread(target=loop, daemon=True).start()
    http.server.ThreadingHTTPServer(("", 8080), Handler).serve_forever()
