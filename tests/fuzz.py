"""Throw hostile calls at the public tracing API. It must never crash, hang or lose a worker. usage: fuzz.py [seconds] [seed]"""
import logging, random, sys, time, threading, gc; logging.disable(50)
import turbo_otel; turbo_otel.install(strict=True)
from turbo_otel import _core, _encode
from opentelemetry import trace, context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter, SpanExportResult
SEC = float(sys.argv[1]) if len(sys.argv) > 1 else 10; seed = int(sys.argv[2]) if len(sys.argv) > 2 else random.randrange(10**6); print("seed", seed)
class N(SpanExporter):
    n = 0
    def export(s, x): _encode.spans_bytes(x); N.n += len(x); return SpanExportResult.SUCCESS
    def shutdown(s): pass
class S(str): pass
class Bad:
    def __str__(s): raise RuntimeError("str")
    def __hash__(s): raise RuntimeError("hash")
class M(dict): pass
class Evil(str):
    def __eq__(s, o): gc.collect(); raise RuntimeError("eq")
    __hash__ = str.__hash__
def worker(sd, end):
    r = random.Random(sd); held = []; ops = 0
    J = [None, 0, -1, 1, 2**63, -2**63 - 1, 2**200, 1.5, float("nan"), True, "", "k", "x" * 5000, "שלום", "\ud800", b"\xff", [1], ["a", None], (), {"a": 1}, {}, S("s"), Bad(), object, M(a=1), Evil("e"), {"k": "v", "n": 1}, {1: 2}, {"": 1}, {"\udfff": "\udfff"}, trace.SpanKind.SERVER, trace.INVALID_SPAN, context.Context(), lambda: 1, {f"k{i}": i for i in range(130)}]
    j = lambda: r.choice(J)
    def attempt(f, *a, **k):
        try: return f(*a, **k)
        except (Exception, SystemError) as e:
            if isinstance(e, SystemError): raise
    KW = ["attributes", "kind", "context", "links", "start_time", "record_exception", "end_on_exit", "bogus", "name"]
    while time.time() < end:
        ops += 1; x = r.random()
        if x < .45:
            name = "ok" if r.random() < .6 else j(); kw = {r.choice(KW): j() for _ in range(r.choice([0, 0, 1, 1, 2, 4]))}; cm = attempt(T.start_as_current_span, name, *[j() for _ in range(r.choice([0, 0, 0, 1, 3, 12, 25]))], **kw)
            if cm is None: continue
            s = attempt(cm.__enter__)
            for _ in range(r.randrange(6)):
                if s is not None: attempt(s.set_attribute, *([j(), j()] if r.random() < .9 else [j() for _ in range(r.randrange(6))]))
            if s is not None and r.random() < .3: held.append(s)
            q = r.random()
            if q < .7: attempt(cm.__exit__, None, None, None)
            elif q < .8: attempt(cm.__exit__, ValueError, ValueError("x"), None)
            elif q < .85: attempt(cm.__exit__)
            elif q < .9: attempt(cm.__enter__)
            elif q < .95: attempt(cm.__exit__, j(), j(), j())
            if r.random() < .1: attempt(cm.__exit__, None, None, None)
        elif x < .6:
            s = attempt(T.start_span, *([j() for _ in range(r.choice([1, 2, 5]))])) or attempt(T.start_span, "m"); held.append(s) if s is not None else None
        elif held:
            s = r.choice(held); m = r.choice(["end", "set_attribute", "set_attributes", "add_event", "update_name", "set_status", "is_recording", "get_span_context", "record_exception", "to_json"])
            attempt(getattr(s, m), *[j() for _ in range(r.randrange(4))])
            if len(held) > 200: del held[:100]
        attempt(context._RUNTIME_CONTEXT._current_context.set, context.Context()) if r.random() < .05 else None
    total.append(ops)
p = TracerProvider(shutdown_on_exit=False); p.add_span_processor(BatchSpanProcessor(N(), schedule_delay_millis=50)); T = p.get_tracer("f")
total = []; end = time.time() + SEC; ts = [threading.Thread(target=worker, args=(seed + i, end)) for i in range(3)]; [t.start() for t in ts]; [t.join() for t in ts]
assert len(total) == 3, "a worker died"; p.shutdown(); gc.collect(); print("OK |", sum(total), "hostile operations,", N.n, "spans exported")
