"""The startup check: passes on this SDK when its version is unlisted, and notices when turbo is made wrong on purpose."""
import logging, os, sys, time, types; logging.disable(50)
for k in [k for k in os.environ if k.startswith("TURBO_OTEL")]: del os.environ[k]
import turbo_otel; from turbo_otel import _tested; from importlib.metadata import version
from opentelemetry import trace; from opentelemetry.sdk import trace as st
v = version("opentelemetry-sdk"); mm = tuple(map(int, v.split(".")[:2])); _tested.TESTED = frozenset({"%d.%d.99" % mm})
t = time.perf_counter(); assert turbo_otel.install(), turbo_otel.status(); ms = (time.perf_counter() - t) * 1e3; assert turbo_otel.status()["verified"] == "startup check"
assert trace.get_current_span() is trace.INVALID_SPAN; turbo_otel.uninstall()
from turbo_otel import _core as K, _encode as E; n = missed = 0
def breaks(what, owner, name, new, applies=True):
    global n, missed
    if not applies: return
    n += 1; old = owner.__dict__[name]; setattr(owner, name, new(old))
    try:
        b = dict(st.Tracer.__dict__)
        if turbo_otel.install(): missed += 1; print("NOT NOTICED:", what); turbo_otel.uninstall()
        else: assert dict(st.Tracer.__dict__) == b and "startup check" in turbo_otel.status()["reason"] or "setup failed" in turbo_otel.status()["reason"], turbo_otel.status()
    finally: setattr(owner, name, old)
P = K._Plan; S = K.TurboSpan; real = K._start
def after(f):
    def w(*a, **k):
        s = real(*a, **k)
        if s is not None: f(s)
        return s
    return lambda old: w
def plan(f):
    def mk(old):
        def init(p, tr): old(p, tr); f(p)
        return init
    return mk
breaks("KeyboardInterrupt handling", K, "_EXC", lambda o: Exception if o is BaseException else BaseException)
from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter
q = st.TracerProvider(shutdown_on_exit=False); q.add_span_processor(BatchSpanProcessor(ConsoleSpanExporter()))
breaks("random flag on roots", K, "_ROOTFL", lambda o: 4 - o, P(q.get_tracer("x")).simple)        # only used on the shortest path; SDKs without it do not read it
breaks("random flag from parent", K, "_RAND", lambda o: not o)
breaks("frozen during _on_ending", S, "_is_mutable", lambda o: (lambda s: s._end_time is None) if hasattr(st.Span, "_is_mutable") else (lambda s: True), hasattr(st.SpanProcessor, "_on_ending"))
breaks("sampler ignored", P, "__init__", plan(lambda p: p.__dict__.update(root=True, local=True, remote=True, always=True)))
breaks("processors skipped", P, "__init__", plan(lambda p: p.__dict__.update(proc=K._sdk.SynchronousMultiSpanProcessor())))
breaks("start time ignored", K, "_start", after(lambda s: s.__dict__.update(_start_time=5000000)))
breaks("trace state lost", K, "_start", after(lambda s: s.__dict__.update(_ts=None)))
breaks("remote flag lost", K, "_start", after(lambda s: s.__dict__.update(_rem=False)), E._FLAGS)        # older SDKs do not send it
breaks("links lost by the encoder", E, "turbo_span", lambda o: (lambda s: o(s) if s._ts else b""))
breaks("wrong span flags on the wire", E, "_TAIL", lambda o: o[:2] if len(o) > 2 else o + b"\x85\x01\x00\x01\x00\x00")
breaks("wrong number encoding", E, "attrs", lambda o: (lambda a, items, keys: o(a, [(k, x + 1 if type(x) is int else x) for k, x in items], keys)))
breaks("attribute limit", S, "_slow", lambda o: (lambda s, a, one=False: s._d.update(a)))
breaks("event order", S, "add_event" if "add_event" in S.__dict__ else "set_status", lambda o: (lambda s, *a, **k: None))
breaks("parent", K, "_ref", lambda o: (lambda x: (lambda: None)))
class Extra(st._Span):                                            # a future SDK that stores something new on each span
    pass
init = st._Span.__init__
def more(s, *a, **k): init(s, *a, **k); s._brand_new = 1
st._Span.__init__ = more; n += 1
if turbo_otel.install(): missed += 1; print("NOT NOTICED: new span field"); turbo_otel.uninstall()
else: assert "_brand_new" in turbo_otel.status()["reason"], turbo_otel.status()
st._Span.__init__ = init
assert turbo_otel.install(); print("OK |" if not missed else "FAIL |", f"{n - missed}/{n} planted faults noticed, check took {ms:.0f} ms"); sys.exit(bool(missed))
