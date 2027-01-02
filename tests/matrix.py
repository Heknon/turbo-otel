"""Test turbo-otel against many SDK and Python versions. Needs uv.
usage: matrix.py OUT.json [--jobs N] [--sdk 1.38.0,1.46.2] [--python 3.12,3.13] [--index URL]   (default: every release on one Python each, and the newest three plus 1.24, 1.30 and 1.38 on all)"""
import argparse, concurrent.futures as cf, json, os, re, subprocess, sys, time
A = argparse.ArgumentParser(); A.add_argument("out"); A.add_argument("--jobs", type=int, default=2); A.add_argument("--sdk"); A.add_argument("--python"); A.add_argument("--index"); a = A.parse_args()
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); W = os.environ.get("MATRIX_DIR", "/tmp/turbo-matrix"); IDX = ["--index-url", a.index] if a.index else []
PY = ["3.8", "3.9", "3.10", "3.11", "3.12", "3.13", "3.14"]; key = lambda v: tuple(map(int, re.findall(r"\d+", v)))[:3]
def sh(*c, **k): return subprocess.run(c, capture_output=True, text=True, stdin=subprocess.DEVNULL, **k)
def releases():
    o = sh(sys.executable, "-m", "pip", "index", "versions", "opentelemetry-sdk", *IDX).stdout
    return sorted(re.search(r"Available versions: (.*)", o).group(1).split(", "), key=key)
def ensure(py):
    if sh("uv", "python", "find", py).returncode: sh("uv", "python", "install", py)
def run(job):
    v, py = job; d = f"{W}/v-{v}-{py}"; t = time.time(); old = key(v) < (1, 18); P = f"{d}/bin/python"
    pk = [f"opentelemetry-sdk=={v}"] + ([f"opentelemetry-exporter-otlp-proto-http=={v}"] if key(v) >= (1, 5) else []) + ([] if old else [f"opentelemetry-exporter-otlp-proto-grpc=={v}"])
    if key(v) >= (1, 40): pk.append("opentelemetry-instrumentation-logging")
    if key(v) < (1, 25): pk.append("setuptools<80")
    r = sh("uv", "venv", "-q", "--clear", "-p", py, d); r = r if r.returncode else sh("uv", "pip", "install", "-q", "-p", P, *IDX, *pk)
    if r.returncode: return dict(sdk=v, py=py, result="cannot install", detail=" ".join(r.stderr.split())[-260:])
    env = {**os.environ, "PYTHONPATH": f"{ROOT}/src", "PYTHONWARNINGS": "ignore"}; det = {}; ok = True
    for s in (["fallback"] if old else ["differential", "edge", "fallback", "selfcheck"]):
        try: o = sh(P, f"{ROOT}/tests/{s}.py", env=env, timeout=600); out = (o.stdout + (o.stderr if o.returncode else ""))[-900:]; rc = o.returncode
        except subprocess.TimeoutExpired: rc, out = 1, "timeout"
        det[s] = out.strip(); ok &= rc == 0
    sh("rm", "-rf", d); return dict(sdk=v, py=py, result=("falls back" if old else "pass") if ok else "FAIL", detail=det, secs=round(time.time() - t))
os.makedirs(W, exist_ok=True); R = a.sdk.split(",") if a.sdk else [v for v in releases() if key(v) >= (1, 0)]
if a.python: jobs = [(v, p) for v in R for p in a.python.split(",")]
else:
    new = [v for v in R if key(v) >= (1, 18)]; full = set(new[-3:] + [v for v in new if v in ("1.38.0", "1.30.0", "1.24.0")]); jobs = []
    for i, v in enumerate(R):
        fit = PY[1:5] if key(v) < (1, 27) else PY[2:] if key(v) >= (1, 40) else PY[1:]
        if (1, 18) <= key(v) < (1, 34): jobs.append((v, "3.8"))          # 1.33 is the last SDK for 3.8
        jobs += [(v, p) for p in (fit if v in full else [fit[i % len(fit)] if key(v) >= (1, 18) else "3.10"])]
for p in sorted({p for _, p in jobs}, key=key): ensure(p)
res = []; print(len(jobs), "jobs", flush=True)
with cf.ThreadPoolExecutor(a.jobs) as ex:
    for f in cf.as_completed([ex.submit(run, j) for j in jobs]):
        r = f.result(); res.append(r); json.dump(sorted(res, key=lambda r: (key(r["sdk"]), key(r["py"]))), open(a.out, "w"), indent=1); print(r["sdk"], r["py"], r["result"], r.get("secs", ""), "" if r["result"] in ("pass", "falls back") else str(r["detail"])[:700], flush=True)
bad = [r for r in res if r["result"] not in ("pass", "falls back")]; print("DONE", len(res), "jobs,", len(bad), "failed or not installable"); sys.exit(bool(bad))
