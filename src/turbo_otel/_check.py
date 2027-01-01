"""Startup check for SDK versions that are not on the tested list: the same scenarios run on stock and on turbo must give the same spans."""
import inspect, json, logging
from opentelemetry import context as C, trace as T
from opentelemetry.context.context import Context
from opentelemetry.sdk import trace as S
from opentelemetry.sdk.trace import sampling as A
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter, SpanExportResult
from opentelemetry.trace import Link, NonRecordingSpan, SpanContext, SpanKind, Status, StatusCode, TraceFlags, TraceState

class _Keep(SpanExporter):
    def __init__(self): self.got = []
    def export(self, spans): self.got += spans; return SpanExportResult.SUCCESS
    def shutdown(self): pass
    def force_flush(self, timeout_millis=30000): return True
class _Hook(S.SpanProcessor):
    """Sees spans the way a custom processor does, and changes them at every point where that is allowed."""
    def __init__(self): self.got = []; self.seen = []; self.fields = set()
    def on_start(self, span, parent_context=None):
        self.fields.update(vars(span)); span.set_attribute("hook", True); self.seen.append((span.name, span.is_recording(), parent_context is None, span.end_time))
    def _on_ending(self, span): span.set_attribute("late", 1); span.add_event("late"); self.seen.append(("ending", span.is_recording()))
    def on_end(self, span): self.got.append(span); self.seen.append(("end", span.name, span.end_time is not None))

def _ctx(sampled, remote=True, flags=None, state=True): return T.set_span_in_context(NonRecordingSpan(SpanContext(0xabc << 64 | 7, 0xdef, remote, TraceFlags(flags if flags is not None else int(sampled)), TraceState([("k", "v")]) if state else None)), Context())
def _play(t, log):
    """Ordinary and awkward uses of one tracer."""
    def see(s): c = s.get_span_context(); log.append((type(s).__name__ == "NonRecordingSpan", s.is_recording(), c.is_valid, c.is_remote, int(c.trace_flags)))
    for i in range(30):                                     # enough to reach the generated encoders
        with t.start_as_current_span("row", attributes={"i": i, "f": i * .5, "s": "v%d" % i, "b": i % 2 == 0}) as s: s.set_attribute("n", -i)
    with t.start_as_current_span("root", kind=SpanKind.SERVER, attributes={"a": 1}) as r:
        see(r); log.append(T.get_current_span() is r)
        with t.start_as_current_span("kid") as k:
            see(k); k.set_attributes({"x": "y", "z": [1, 2], "bad": object(), "none": None, "": 1}); k.set_attribute("x", "again"); k.update_name("renamed")
            k.add_event("e", {"n": 1}, 5); k.set_status(Status(StatusCode.ERROR, "d")); k.set_status(StatusCode.OK); k.set_status(StatusCode.ERROR)
            if hasattr(k, "add_link"): k.add_link(r.get_span_context(), {"l": 1})
        log.append(getattr(k, "parent", None) is r.get_span_context()); log.append(k.is_recording()); k.set_attribute("after", 1); k.add_event("after"); k.end(); k.update_name("after")
        t.start_span("linked", links=[Link(r.get_span_context(), {"q": "w"})], start_time=10, kind=SpanKind.CLIENT).end(20)
        x = t.start_span("timed", attributes={"t": (1, 2), "u": b"raw"}, start_time=10); x.record_exception(ValueError("v"), {"more": 1}); x.end(end_time=30)
        with T.use_span(t.start_span("used"), end_on_exit=True): t.start_span("inner").end()
    for e in (ValueError("boom"), KeyboardInterrupt(), GeneratorExit()):
        for kw in ({}, {"record_exception": False}, {"set_status_on_exception": False}):
            try:
                with t.start_as_current_span("raises", **kw): raise e
            except BaseException as got: log.append(got is e)
    with t.start_as_current_span("open", end_on_exit=False) as o: pass
    log.append(o.is_recording()); o.end()
    for c in (Context(), _ctx(True), _ctx(False), _ctx(True, False), _ctx(True, flags=3), _ctx(True, flags=2), _ctx(True, state=False), _ctx(True, False, state=False), T.set_span_in_context(T.INVALID_SPAN, Context())):
        with t.start_as_current_span("given", c) as s: see(s); t.start_span("below").end()
        s = t.start_span("given2", context=c); see(s); s.end()
    with t.start_as_current_span("many") as s:
        for i in range(140): s.set_attribute("k%d" % i, i)
        for i in range(140): s.add_event("e%d" % i)
    @t.start_as_current_span("deco")
    def f(): return T.get_current_span().is_recording()
    @t.start_as_current_span("adeco")
    async def g(): return T.get_current_span().is_recording()
    log.append((f(), f(), inspect.iscoroutinefunction(g)))
    k = g()
    try: k.send(None)
    except StopIteration as e: log.append(e.value)
    log.append(T.get_current_span().get_span_context().is_valid)

def _attrs(a): return sorted((k, type(v).__name__, repr(v)) for k, v in (a or {}).items() if k != "exception.stacktrace")
def _json(s):
    try: return sorted(json.loads(s.to_json()))
    except Exception as e: return type(e).__name__
def _flat(spans):
    """Spans as plain data, with ids replaced by order of appearance and clock times by whether they make sense."""
    ids = {}; n = lambda i: ids.setdefault(i, len(ids)) if i not in (0xabc << 64 | 7, 0xdef, 0) else hex(i); out = []
    def ctx(c): return None if c is None else (n(c.trace_id), n(c.span_id), c.is_remote, int(c.trace_flags), dict(c.trace_state or {}))
    def when(x): return x if x < 1000 else "now"
    for s in spans:
        out.append((s.name, str(s.kind), ctx(s.get_span_context()), ctx(s.parent), _attrs(s.attributes), [(e.name, _attrs(e.attributes), when(e.timestamp)) for e in s.events],
                    [(ctx(l.context), _attrs(l.attributes)) for l in s.links], str(s.status.status_code), s.status.description, when(s.start_time), when(s.end_time),
                    s.start_time <= s.end_time, s.dropped_attributes, s.dropped_events, s.dropped_links, s.instrumentation_scope.name, s.resource.attributes.get("r"), _json(s)))
    return out
def run():
    """-> (comparable result, exported spans, names of the fields spans have)"""
    res = S.Resource({"r": 1}); out = []; spans = []; fields = set(); kw = {"shutdown_on_exit": False}
    if "meter_provider" in inspect.signature(S.TracerProvider.__init__).parameters:          # keep the check out of the application's metrics
        from opentelemetry.metrics import NoOpMeterProvider; kw["meter_provider"] = NoOpMeterProvider()
    off = logging.getLogger("opentelemetry"); levels = [(l, l.disabled) for l in [off] + [v for k, v in logging.root.manager.loggerDict.items() if k.startswith("opentelemetry") and isinstance(v, logging.Logger)]]
    token = C.attach(Context())
    try:
        for l, _ in levels: l.disabled = True
        for sampler in (A.ALWAYS_ON, A.DEFAULT_ON, A.DEFAULT_OFF, A.ParentBasedTraceIdRatio(1.0)):
            for kind in ("batch", "hook", "both"):
                p = S.TracerProvider(sampler=sampler, resource=res, **kw); log = []; ends = []
                if kind != "hook": x = _Keep(); ends.append(x); p.add_span_processor(BatchSpanProcessor(x, max_queue_size=4096))
                if kind != "batch": h = _Hook(); ends.append(h); p.add_span_processor(h)
                _play(p.get_tracer("check", "1"), log); p.shutdown(); log.append([getattr(e, "seen", None) for e in ends])
                for e in ends: log.append(_flat(e.got)); spans += e.got; fields |= getattr(e, "fields", fields)
                out.append(log)
    finally:
        for l, d in levels: l.disabled = d
        C.detach(token)
    return out, spans, fields.union(*map(vars, spans))
def compare(stock, turbo):
    """None when turbo gave what stock gave, else what differs."""
    from . import _core, _encode
    (a, _, need), (b, sb, _) = stock, turbo
    if a != b:
        for x, y in zip(a, b):
            for p, q in zip(x, y):
                if p != q: return ("%r instead of %r" % next(((v, u) for u, v in zip(p, q) if u != v), (q, p)) if isinstance(p, list) else "%r instead of %r" % (q, p))[:400]
        return "different number of results"
    if not any(type(s) is _core.TurboSpan for s in sb): return "no span took the fast path"
    lost = sorted(k for s in sb if type(s) is _core.TurboSpan for k in need if not hasattr(s, k))
    if lost: return "spans have new fields: " + ", ".join(sorted(set(lost)))
    want = _encode.TE.encode_spans(sb)
    if type(want).FromString(_encode.spans_bytes(sb)).SerializeToString() != want.SerializeToString(): return "encoded spans differ"
    return None
