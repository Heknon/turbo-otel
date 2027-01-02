"""One random program (same seed, same IDs) on stock OpenTelemetry and on turbo; what goes on the wire must match."""
import sys, os, subprocess, json
if len(sys.argv) == 1:
    R = {}; env = dict(os.environ, PYTHONWARNINGS="ignore", TURBO_OTEL_ALLOW_UNTESTED="1")
    for m in ("stock", "turbo"):
        o = subprocess.run([sys.executable, "-X", "faulthandler", __file__, m], capture_output=True, text=True, env=env)
        if o.returncode or not o.stdout.strip(): print("FAIL", m, "crashed", o.returncode, o.stderr[-1800:]); sys.exit(1)
        R[m] = json.loads(o.stdout.splitlines()[-1])
    bad = 0; note = []
    for m in ("turbo",):
        for sec, v in R["stock"].items():
            if sec == "meta": continue
            w = R[m][sec]
            if v != w:
                bad = 1; d = [(a, b) for a, b in zip(v, w) if a != b]
                print("MISMATCH", m, sec, len(v), len(w), len(d)); print("  stock:", str(d[0][0])[:500] if d else ""); print("  turbo:", str(d[0][1])[:500] if d else "")
        q = R[m]["meta"]; note.append(f"{m}: turbo_spans={q['fast']} encoders={q['enc']}")
        if q["fast"] < 1000 or set(q["enc"].values()) != {"fast"}: bad = 1; print("NOT ACCELERATED", q)
    print("FAIL" if bad else "OK", "|", len(R["stock"]) - 1, "sections |", " | ".join(note)); sys.exit(bad)
mode = sys.argv[1]
import logging, random, asyncio, enum, threading; logging.disable(50)
if mode != "stock": import turbo_otel; turbo_otel.install(strict=True)
from opentelemetry import trace, context, propagate
early = trace.get_tracer("early", "1")                         # ProxyTracer: created before the provider, like module-level tracers
@early.start_as_current_span("dec-early")
def dec_early(x): return x + 1
from opentelemetry.trace import *
from opentelemetry.sdk.trace import TracerProvider, SpanProcessor, SpanLimits
from opentelemetry.sdk.trace.sampling import *
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExportResult
from opentelemetry.exporter.otlp.proto.http import trace_exporter as te
try: from opentelemetry.util import _decorator as ASYNC
except ImportError: ASYNC = None
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest as Rq
fast = [0]
class Cap(te.OTLPSpanExporter):
    def __init__(s, sink): super().__init__(endpoint="http://127.0.0.1:1/"); s.sink = sink
    def export(s, spans):
        fast[0] += sum(type(x).__name__ == "TurboSpan" for x in spans)
        s.sink.append(te.encode_spans(spans).SerializeToString()); return SpanExportResult.SUCCESS
def norm(blobs):
    out = []
    for b in blobs:
        for r in Rq.FromString(b).resource_spans:
            for q in r.scope_spans:
                for s in q.spans:
                    assert s.start_time_unix_nano <= s.end_time_unix_nano or s.end_time_unix_nano < 10**12
                    if s.start_time_unix_nano > 10**15: s.start_time_unix_nano = 1
                    if s.end_time_unix_nano > 10**15: s.end_time_unix_nano = 1
                    for e in s.events:
                        if e.time_unix_nano > 10**15: e.time_unix_nano = 1
                        for a in e.attributes:
                            if a.key == "exception.stacktrace": a.value.string_value = a.value.string_value.splitlines()[-1]
                    out.append((s.SerializeToString() + b"|" + q.scope.SerializeToString() + q.schema_url.encode() + b"|" + r.resource.SerializeToString()).hex())
    return sorted(out)
def prov(sampler=ALWAYS_ON, extra=None, limits=None, sink=None):
    p = TracerProvider(resource=Resource.create({"service.name": "s", "service.instance.id": "x"}), sampler=sampler, span_limits=limits, shutdown_on_exit=False)
    if extra: p.add_span_processor(extra)
    p.add_span_processor(BatchSpanProcessor(Cap(sink), max_queue_size=200000)); return p
class SS(str): pass
class IE(enum.IntEnum): A = 5
class Obj:
    def __str__(self): return "obj"
def program(ts, seed, n, log):
    rnd = random.Random(seed); random.seed(seed)
    V = [lambda: "x" * rnd.choice([0, 1, 16, 127, 128, 300, 20000]), lambda: "שלום 🛵", lambda: rnd.choice([0, 1, -1, 127, 128, 16383, 16384, 2**31, 2**63 - 1, -2**63]),
         lambda: rnd.choice([0.0, -0.0, 1.5, float("inf"), 1e-300]), lambda: True, lambda: False, lambda: 1, lambda: 1.0, lambda: "1"]
    ODD = [lambda: [1, 2], lambda: ("a", "b"), lambda: [], lambda: SS("sub"), lambda: IE.A, lambda: Obj(), lambda: 2**70 if 0 else [True], lambda: b"\x00\x01"]
    key = lambda k: rnd.choice([f"k{k}", "מפתח%d" % k, "K" * 130 + str(k), "same"])
    def remote(): return set_span_in_context(NonRecordingSpan(SpanContext(rnd.getrandbits(128) | 1, rnd.getrandbits(64) | 1, True, TraceFlags(rnd.choice([0, 1, 1, 1])), TraceState([("v", "1")]) if rnd.random() < .4 else None)))
    def one(depth=0):
        kw = {}; r = rnd.random
        if r() < .05: kw["links"] = [Link(SpanContext(5, 6, True, TraceFlags(1)), {"l": 1})]
        if r() < .1: kw["context"] = remote()
        if r() < .05: kw["context"] = context.Context()
        if r() < .3: kw["kind"] = rnd.choice(list(SpanKind))
        if r() < .3: kw["attributes"] = {key(k): rnd.choice(V)() for k in range(rnd.choice([0, 1, 8, 99, 120]))}
        if r() < .05: kw["attributes"] = {"a": rnd.choice(ODD)(), "b": 1}
        if r() < .05: kw["start_time"] = 1000
        if r() < .05: kw["record_exception"] = False
        if r() < .05: kw["set_status_on_exception"] = False
        t = rnd.choice(ts); name = rnd.choice(["row", "", "שם", "n" * 200]); boom = r() < .08; keep = r() < .05
        if keep: kw["end_on_exit"] = False
        cm = t.start_as_current_span(name, **kw); before = get_current_span()
        try:
            with cm as s:
                log.append((s is get_current_span(), s.is_recording(), str(s.get_span_context()), str(getattr(s, "parent", None))))
                for k in range(rnd.choice([0, 1, 5, 20, 140])): s.set_attribute(key(k), rnd.choice(V)())
                if r() < .1: s.set_attribute("odd", rnd.choice(ODD)())
                if r() < .1: s.set_attributes({"m1": 1, "same": "z", "m2": rnd.choice(V)()})
                if r() < .03: s.set_attribute("", 1)
                if r() < .1: s.add_event("e", {"a": 1})
                if r() < .05 and hasattr(s, "add_link"): s.add_link(SpanContext(7, 8, True, TraceFlags(1)), {"late": 1})
                if r() < .05: s.set_status(Status(rnd.choice([StatusCode.OK, StatusCode.ERROR])))
                if r() < .05: s.update_name("renamed")
                if r() < .05: c = {}; propagate.inject(c); log.append(sorted(c.items()))
                if depth < 4 and r() < .5: one(depth + 1)
                if r() < .1:
                    x = t.start_span("manual", attributes={"q": 1}); x.set_attribute(key="kw", value=2)
                    if r() < .5: x.end(); x.end(); x.set_attribute("late", 1); log.append((x.is_recording(), dict(getattr(x, "attributes", {}) or {})))
                    else: x.end(end_time=5000)
                if r() < .05:
                    try:
                        with t.start_span("as-cm") as y: y.set_attribute("i", 1); raise KeyError("k")
                    except KeyError: pass
                if boom: raise rnd.choice([ValueError("bad"), KeyboardInterrupt()])
        except (ValueError, KeyboardInterrupt): pass
        if keep: s.set_attribute("after", 1); s.end()
        assert get_current_span() is before
    for i in range(n): one()
res = {}
def section(name, **k):
    n = k.pop("n", 1500); sink = []; log = []; p = prov(sink=sink, **k); ts = [p.get_tracer("a"), p.get_tracer("b", "1.2", "http://u")]
    program(ts, 7, n, log); p.shutdown(); res[name] = norm(sink); res[name + "/log"] = [str(x) for x in log]
section("wire"); section("parentbased", sampler=ParentBased(ALWAYS_ON)); section("ratio", sampler=ParentBased(TraceIdRatioBased(.3))); section("off", sampler=ALWAYS_OFF, n=100)
section("limits", limits=SpanLimits(max_attributes=10, max_attribute_length=8), n=400); section("nolimit", limits=SpanLimits(max_span_attributes=SpanLimits.UNSET), n=400)
class Hook(SpanProcessor):                                      # a user's own on_start/on_end processor
    def __init__(s): s.o = []
    def on_start(s, span, parent_context=None): span.set_attribute("hook", 1); s.o.append(("start", span.name, str(span.context), str(span.parent), str(dict(span.attributes))))
    def on_end(s, span):
        try: j = json.loads(span.to_json())
        except TypeError as e: s.o.append(("to_json", str(e))); return       # some releases cannot render bytes
        j["start_time"] = j["end_time"] = 0
        for e in j["events"]: e["timestamp"] = 0; e["attributes"].pop("exception.stacktrace", None)
        s.o.append(("end", json.dumps(j), span.dropped_attributes, len(span.events), len(span.links), span.resource.attributes["service.name"], span.instrumentation_scope.name, span.status.status_code.name))
h = Hook(); section("hook", extra=h, n=400); res["hook/seen"] = [str(x) for x in h.o]
# decorators, async, threads, proxies
sink = []; p = prov(sink=sink); trace.set_tracer_provider(p); t = p.get_tracer("d"); random.seed(3)
@t.start_as_current_span("dec", attributes={"z": 1})
def f(n): return n if n == 0 else f(n - 1)
@early.start_as_current_span("adec")
async def g(i): await asyncio.sleep(0); ASYNC and get_current_span().set_attribute("i", i); return get_current_span().name
f(3); dec_early(1)
async def main():
    with early.start_as_current_span("main"): 
        for i in range(5): assert await g(i) == ("adec" if ASYNC else "main")
        assert get_current_span().name == "main"
asyncio.run(main()); assert f.__name__ == "f" and (asyncio.iscoroutinefunction(g) or not ASYNC)
p.force_flush(); res["decorators"] = norm(sink); sink.clear()
async def many():
    async def w(i):
        with t.start_as_current_span("w") as a:
            a.set_attribute("i", i); await asyncio.sleep(0)
            with t.start_as_current_span("c") as c: await asyncio.sleep(0); assert c.parent.span_id == a.context.span_id and get_current_span() is c
            assert get_current_span() is a
    await asyncio.gather(*(w(i) for i in range(500)))
asyncio.run(many())
def th():
    for i in range(5000):
        with t.start_as_current_span("t") as a:
            a.set_attribute("i", i)
            with t.start_as_current_span("u") as b: assert b.parent.span_id == a.context.span_id
T = [threading.Thread(target=th) for _ in range(8)]; [x.start() for x in T]; [x.join() for x in T]; p.force_flush()
res["concurrent"] = [len(norm(sink))]
p.shutdown()
# SDK self-metrics must keep counting where the release has them
os.environ["OTEL_PYTHON_SDK_INTERNAL_METRICS_ENABLED"] = "true"
from opentelemetry import metrics as MA
from opentelemetry.sdk.metrics import MeterProvider; from opentelemetry.sdk.metrics.export import InMemoryMetricReader
early_p = prov(sink=[]); early_t = early_p.get_tracer("m")
with early_t.start_as_current_span("before-meter"): pass
rd = InMemoryMetricReader(); MA.set_meter_provider(MeterProvider(metric_readers=[rd], shutdown_on_exit=False)); out = []
for q in (early_t, prov(sink=[]).get_tracer("m2")):
    for i in range(20):
        with q.start_as_current_span("a"):
            with q.start_as_current_span("b"): pass
    q.start_span("never-ended")
d = rd.get_metrics_data()
for rm in (d.resource_metrics if d else []):
    for sm in rm.scope_metrics:
        for mt in sm.metrics:
            if ".span." in mt.name and "processor" not in mt.name: out += [f"{mt.name} {sorted(x.attributes.items())} {getattr(x, 'value', None)}" for x in mt.data.data_points]
res["self metrics"] = sorted(out); del os.environ["OTEL_PYTHON_SDK_INTERNAL_METRICS_ENABLED"]
class Boom(SpanProcessor):                                      # processors that raise: same visible behaviour as stock
    def on_start(s, span, parent_context=None):
        if span.name == "start-boom": raise RuntimeError("on_start")
    def on_end(s, span):
        if span.name == "end-boom": raise RuntimeError("on_end")
sink = []; p = prov(sink=sink, extra=Boom()); t = p.get_tracer("boom"); random.seed(5); out = []
for n in ("fine", "start-boom", "end-boom", "fine"):
    try:
        with t.start_as_current_span(n): pass
        out.append(n + " ok")
    except RuntimeError as e: out.append(n + " raised " + str(e))
    tok = context.attach(context.Context()); context.detach(tok)
p.shutdown(); res["raising processor"] = out + norm(sink)
# logs
import importlib, traceback
L = None
for m in ("opentelemetry.sdk.logs", "opentelemetry.sdk._logs"):
    try: L = importlib.import_module(m); break
    except ImportError: pass
H = getattr(L, "LoggingHandler", None)
if H is None: from opentelemetry.instrumentation.logging.handler import LoggingHandler as H
LX = importlib.import_module(L.__name__ + ".export"); le = None
for m in ("log_exporter", "_log_exporter"):
    try: le = importlib.import_module("opentelemetry.exporter.otlp.proto.http." + m); break
    except ImportError: pass
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest as LR
blobs = []
Ok = getattr(LX, "LogRecordExportResult", None) or LX.LogExportResult
class LCap(le.OTLPLogExporter):
    def __init__(s): super().__init__(endpoint="http://127.0.0.1:1/")
    def export(s, batch): blobs.append(le.encode_logs(batch).SerializeToString()); return Ok.SUCCESS
lp = L.LoggerProvider(resource=Resource.create({"service.name": "s", "service.instance.id": "x"}), shutdown_on_exit=False)
lp.add_log_record_processor(LX.BatchLogRecordProcessor(LCap()))
logging.disable(0); lg = logging.getLogger("app.x"); lg.propagate = False; lg.setLevel(1); lg.addHandler(H(logger_provider=lp))
if hasattr(logging, "captureWarnings"): logging.captureWarnings(False)
p = prov(sink=[]); t = p.get_tracer("l"); rnd = random.Random(9); random.seed(9)
def emit(i):
    k = rnd.random(); ex = {"row": i, "ratio": i * .5, "ok": i % 2 == 0, "שם": "ערך", "big": "x" * rnd.choice([0, 5, 200, 20000])} if k < .7 else None
    if k < .1: ex["odd"] = rnd.choice([[1, 2], ("a", "b"), 2**62])
    lv = rnd.choice([10, 20, 30, 40, 50])
    if k > .95:
        try: raise ValueError("bad %d" % i)
        except ValueError: lg.exception("boom שלום", extra=ex)
    else: lg.log(lv, rnd.choice(["row %d done", "שורה %d", "%d" + "y" * 300]), i, extra=ex)
for i in range(1500):
    if i % 3: emit(i)
    else:
        with t.start_as_current_span("s"): emit(i)
lp.shutdown(); out = []
for b in blobs:
    for r_ in LR.FromString(b).resource_logs:
        for q in r_.scope_logs:
            for x in q.log_records:
                assert x.time_unix_nano > 10**15; x.time_unix_nano = 1
                if x.observed_time_unix_nano: x.observed_time_unix_nano = 1
                for a in x.attributes:
                    if a.key == "code.lineno" or a.key == "code.line.number": a.value.int_value = 1
                out.append((x.SerializeToString() + b"|" + q.scope.SerializeToString() + q.schema_url.encode() + b"|" + r_.resource.SerializeToString() + r_.schema_url.encode()).hex())
assert len(out) == 1500, len(out); res["logs"] = out
res["meta"] = {"fast": fast[0], "enc": {} if mode == "stock" else turbo_otel.status()["encoders"]}
print(json.dumps(res)); sys.stdout.flush(); os._exit(0)
