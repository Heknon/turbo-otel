"""Real frameworks into a real OpenTelemetry Collector, on stock and on turbo; the span trees must match. Run setup.sh first.
usage: run.py [words from scenario names]"""
import subprocess as sp, os, sys, time, json, collections, signal, urllib.request, urllib.error, concurrent.futures as cf, hashlib
H = os.path.dirname(os.path.abspath(__file__)); W = os.environ.get("E2E_WORK", H + "/.work"); B = W + "/venv/bin/"; O = W + "/out.jsonl"; COL = W + "/otelcol-contrib"
VOL = ("pid", "port", "thread.", "url", "http.url", "id", "celery.message_id", "hostname", "stacktrace", "origin", "delivery", "eta", "reply_to", "correlation", "peer", "timestart", "client", "host", "retries")
base = {k: v for k, v in os.environ.items() if "proxy" not in k.lower() and not k.startswith(("OTEL", "PYTHON"))}
base["PATH"] = B + ":" + base["PATH"]; base.update(OTEL_EXPORTER_OTLP_PROTOCOL="http/protobuf", OTEL_METRICS_EXPORTER="none", OTEL_LOGS_EXPORTER="otlp", OTEL_SERVICE_NAME="qa", PYTHONWARNINGS="ignore")
os.environ["E2E_OUT"] = O
def val(v): return json.dumps(v, sort_keys=True)
def read():
    S = []; L = []
    D = json.JSONDecoder(); txt = open(O, errors="replace").read(); i = 0
    while i < len(txt):
        while i < len(txt) and txt[i].isspace(): i += 1
        if i >= len(txt): break
        try: d, i = D.raw_decode(txt, i)
        except ValueError: i = txt.find('{"resourceSpans"', i + 1); i = len(txt) if i < 0 else i; continue      # cut off by kill -9
        for r in d.get("resourceSpans", []): S += [dict(x, scope=q["scope"].get("name")) for q in r["scopeSpans"] for x in q["spans"]]
        for r in d.get("resourceLogs", []): L += [x for q in r["scopeLogs"] for x in q["logRecords"]]
    return S, L
def canon(S):
    kids = collections.defaultdict(list); ids = {(s["traceId"], s["spanId"]) for s in S}; assert len(ids) == len(S), "duplicate spans"
    for s in S: kids[s["traceId"], s.get("parentSpanId", "")].append(s)
    def at(a): return [(x["key"], "~" if any(v in x["key"] for v in VOL) else val(x["value"])) for x in a or []]
    sys.setrecursionlimit(5000)
    def f(s):
        assert int(s["startTimeUnixNano"]) <= int(s["endTimeUnixNano"])
        me = [s["name"], s["kind"], s["scope"], s.get("flags"), val(s.get("status")), sorted(at(s.get("attributes"))), [(e["name"], at(e.get("attributes"))) for e in s.get("events", [])], len(s.get("links", [])), sorted(f(k) for k in kids[s["traceId"], s["spanId"]])]
        return hashlib.md5(repr(me).encode()).hexdigest() if not DBG else repr(me)
    roots = [s for s in S if (s["traceId"], s.get("parentSpanId", "")) not in ids]
    return collections.Counter(f(s) + ("" if not s.get("parentSpanId") else " ORPHAN") for s in roots), sum(1 for s in roots if s.get("parentSpanId"))
DBG = False
if not os.environ.get("DEFQ"): base["OTEL_BSP_MAX_QUEUE_SIZE"] = "200000"; base["OTEL_BLRP_MAX_QUEUE_SIZE"] = "200000"
def wait(u):
    for _ in range(100):
        try: urllib.request.urlopen(u, timeout=2); return
        except urllib.error.HTTPError: return
        except Exception: time.sleep(.1)
    raise SystemExit("server did not start " + u)
def hit(P):
    def g(u):
        try: urllib.request.urlopen(u, timeout=30).read(); return 200
        except urllib.error.HTTPError as e: return e.code
    with cf.ThreadPoolExecutor(20) as e: return collections.Counter(e.map(g, P))
def web(env, cmd, port, paths, sig=signal.SIGTERM):
    env = dict(env, PORT=str(port)); p = sp.Popen([B + "opentelemetry-instrument", *cmd], env=env, cwd=H, stdout=open(W + "/srv.log", "w"), stderr=sp.STDOUT)
    wait(f"http://127.0.0.1:{port}/none"); r = hit([f"http://127.0.0.1:{port}{x}" for x in paths]); time.sleep(float(os.environ.get("DRAIN", "6"))); p.send_signal(sig); p.wait(30); return dict(r)
fa = [f"/{k}/{n}" for n in range(80) for k in ("item", "sync", "fan", "stream", "boom")]; fl = [f"/{k}/{n}" for n in range(200) for k in "ax"]
def celery(env, pool):
    sp.run(["redis-cli", "-p", "6390", "script", "flush"], stdout=sp.DEVNULL); sp.run(["redis-cli", "-p", "6390", "flushall"], stdout=sp.DEVNULL)
    w = sp.Popen([B + "opentelemetry-instrument", B + "celery", "-A", "cel", "worker", "-c", "3", "-P", pool, "-l", "ERROR", "--without-gossip", "--without-mingle"], env=env, cwd=H, stdout=open(W + "/srv.log", "w"), stderr=sp.STDOUT); time.sleep(4)
    r = sp.run([B + "opentelemetry-instrument", B + "python", "cel.py"], env=env, cwd=H, capture_output=True, text=True, timeout=120); time.sleep(1); w.terminate(); w.wait(40); return r.returncode, r.stderr[-300:]
def etl(env, *a, script="etl.py"):
    r = sp.run([B + "python", script, *a], env=env, cwd=H, capture_output=True, text=True, timeout=200); return r.returncode, "" if r.returncode in (0, 3) or "crash" in a else r.stderr[-500:]
G = dict(OTEL_EXPORTER_OTLP_PROTOCOL="grpc", PROTO="grpc")
SC = {"fastapi uvicorn 2 workers uvloop http": lambda e: web(e, ["uvicorn", "web:app", "--port", "8101", "--workers", "2", "--loop", "uvloop", "--log-level", "critical"], 8101, fa),
 "fastapi uvicorn asyncio grpc SIGINT": lambda e: web({**e, **G}, ["uvicorn", "web:app", "--port", "8102", "--loop", "asyncio", "--log-level", "critical"], 8102, fa, signal.SIGINT),
 "gunicorn+uvicorn worker": lambda e: web(e, ["gunicorn", "web:app", "-k", "uvicorn.workers.UvicornWorker", "-w", "2", "-b", "127.0.0.1:8103"], 8103, fa),
 "flask gunicorn gthread prefork gzip": lambda e: web({**e, "OTEL_EXPORTER_OTLP_COMPRESSION": "gzip"}, ["gunicorn", "flaskapp:app", "-w", "3", "--threads", "4", "-b", "127.0.0.1:8104"], 8104, fl),
 "flask gunicorn sync max-requests recycling": lambda e: web(e, ["gunicorn", "flaskapp:app", "-w", "2", "--max-requests", "37", "-b", "127.0.0.1:8105"], 8105, fl),
 "celery prefork": lambda e: celery(e, "prefork"), "celery threads grpc": lambda e: celery({**e, **G}, "threads"), "gevent": lambda e: etl(e, script="gev.py")}
for m in ("fork", "spawn", "forkserver", "threads", "aio", "gen", "exit", "crash", "big", "deep"): SC["etl " + m] = lambda e, m=m: etl(e, m)
for m in ("fork", "threads", "big"): SC["etl " + m + " grpc"] = lambda e, m=m: etl({**e, **G}, m)
if __name__ == "__main__":
    pick = sys.argv[1:]; bad = 0; redis = sp.Popen(["redis-server", "--port", "6390", "--save", ""], stdout=sp.DEVNULL) if not pick or any("celery" in p for p in pick) else None
    for n, f in SC.items():
        if pick and not any(p in n for p in pick): continue
        R = {}
        for m in ("stock", "turbo"):
            if os.path.exists(O): os.remove(O)
            c = sp.Popen([COL, "--config", H + "/collector.yaml"], stdout=sp.DEVNULL, stderr=open(W + "/col.log", "w")); wait("http://127.0.0.1:4318/")
            try: r = f({**base, **({"TURBO": "1"} if m == "turbo" else {})})
            except Exception as e: r = repr(e)[:300]
            time.sleep(.6); c.terminate(); c.wait(); S, L = read(); assert S, f"no spans arrived ({n}, {m}): {r}"; os.replace(O, f"{W}/{m}.jsonl"); C, orph = canon([x for x in S if not ("celery" in n and x["scope"].endswith("redis"))]); lk = collections.Counter((val(x.get("body")), x.get("severityNumber"), bool(x.get("traceId")) and (x["traceId"], x["spanId"]) in {(y["traceId"], y["spanId"]) for y in S} if len(L) < 3000 else 0, tuple(sorted(a["key"] for a in x.get("attributes", [])))) for x in L if "celery" not in n and "GET /" not in val(x.get("body"))); R[m] = (r, len([x for x in S if not ("celery" in n and x["scope"].endswith("redis"))]), len(L) if "celery" not in n else 0, orph, C, lk)
        s, t = R["stock"], R["turbo"]; same = s == t; bad += not same
        print("SAME" if same else "DIFF", n, "| spans", t[1], "logs", t[2], "orphans", t[3], "|", t[0], "" if same else f"\n   stock: {s[:4]}  only-stock {sum((s[4]-t[4]).values())} only-turbo {sum((t[4]-s[4]).values())}", flush=True)
    if redis: redis.terminate()
    print("FAIL" if bad else "OK", "|", bad, "scenarios differ"); sys.exit(bool(bad))
