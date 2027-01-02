"""Span object, tracer entry points and context switching."""
import asyncio, functools, inspect, logging, os, random, threading
from weakref import ref as _ref
from time import time_ns
from types import MappingProxyType
from opentelemetry import context as _c, trace as _t
from opentelemetry.context.context import Context
from opentelemetry.context.contextvars_context import ContextVarsRuntimeContext
from opentelemetry.attributes import BoundedAttributes
from opentelemetry.sdk import trace as _sdk
from opentelemetry.sdk.trace import sampling as _s, id_generator as _g, export as _x
from opentelemetry.sdk.util import BoundedList
from opentelemetry.trace import SpanContext, SpanKind, Status, StatusCode, TraceFlags
from opentelemetry.trace.propagation import _SPAN_KEY as KEY
try: from opentelemetry.util import _decorator as _dec      # older APIs do not special-case async functions
except ImportError: _dec = None

from collections import OrderedDict
_OD = isinstance(BoundedAttributes()._dict, OrderedDict)
_log = logging.getLogger("turbo_otel")
_PRIM = frozenset((str, int, float, bool)); _STR = frozenset((str,))
_UNSET = Status(StatusCode.UNSET); _INTERNAL = SpanKind.INTERNAL
_new = object.__new__; _bits = random.getrandbits
_stock_start = _sdk.Tracer.start_span
_CV = None
_RAND = hasattr(_g.RandomIdGenerator, "is_trace_id_random")
_INHERIT = "parent_span_context.trace_flags.random" in inspect.getsource(_stock_start)      # 1.42.0 sets the flag from its own generator instead
_EXC = BaseException if "except BaseException" in inspect.getsource(_t.use_span) else Exception   # 1.31.0 also records KeyboardInterrupt etc.

# ---------------------------------------------------------------- per-tracer plan
def _on(s): return type(s) in (_s.StaticSampler, _s._AlwaysOn) and s._decision is _s.Decision.RECORD_AND_SAMPLE
def _wake(b):
    if not b._worker_awaken.is_set(): b._worker_awaken.set()
def _notify(sp):
    with sp.condition: sp.condition.notify()
class _Plan:
    """What is known to be safe for one tracer. Rebuilt whenever the tracer's configuration changes."""
    def __init__(p, tr):
        p.procs = tr.span_processor._span_processors; p.sampler = sm = tr.sampler; p.resource = tr.resource
        p.scope = tr._instrumentation_scope; p.info = tr.instrumentation_info; p.limits = L = tr._span_limits
        p.proc = tr.span_processor; p.gen = tr.id_generator
        p.root = p.local = p.remote = p.always = False; p.q = None
        if _on(sm): p.root = p.local = p.remote = p.always = True
        elif type(sm) in (_s.ParentBased, _s.ParentBasedTraceIdRatio, _s._ParentBasedAlwaysOn, _s._ParentBasedAlwaysOff):
            p.root = _on(sm._root); p.local = _on(sm._local_parent_sampled); p.remote = _on(sm._remote_parent_sampled)
        # SDK self-metrics (otel.sdk.span.*). metered: call them. probe: a proxy that does nothing until a MeterProvider is set.
        p.probe = None; m = getattr(tr, "_tracer_metrics", None); p.metered = m is not None and type(m).__name__ != "NoOpTracerMetrics"; p.tm = m
        if p.metered:
            c = getattr(m, "_started_spans", None)
            if type(c).__name__.startswith("NoOp"): p.metered = False
            elif type(c).__name__ == "_ProxyCounter" and getattr(c, "_real_instrument", 0) is None: p.metered = False; p.probe = c
        # SDK 1.40 asks the provider's configurator on every span
        p.prov = p.cfgf = None; prov = getattr(tr, "_tracer_provider", None); own = True
        if prov is not None and hasattr(prov, "_tracer_configurator") and not hasattr(tr, "_tracer_config"):
            p.prov = prov; p.cfgf = prov._tracer_configurator; own = p.cfgf is _sdk._default_tracer_configurator
        ok = type(tr) is _sdk.Tracer and own \
            and L.max_span_attribute_length is None and (L.max_span_attributes is None or L.max_span_attributes >= 100)
        if not ok: p.root = p.local = p.remote = False
        p.rand = type(p.gen) is _g.RandomIdGenerator
        p.bp = None; p.hooked = True                # hooked: call the processors the normal way
        if type(p.proc) is _sdk.SynchronousMultiSpanProcessor and len(p.procs) == 1 and type(p.procs[0]) is _x.BatchSpanProcessor:
            sp = p.procs[0]; b = getattr(sp, "_batch_processor", None)
            if b is not None:                       # SDK >= 1.34
                if getattr(b, "_schedule_delay", 1) != 0:
                    p.q = b._queue; p.maxq = b._max_queue_size; p.thr = b._max_export_batch_size
                    p.down = "_shutdown"; p.emit = b.emit; p.wake = functools.partial(_wake, b); p.bp = b
            elif all(hasattr(sp, a) for a in ("queue", "condition", "done", "max_queue_size", "max_export_batch_size")):
                p.q = sp.queue; p.maxq = sp.max_queue_size; p.thr = sp.max_export_batch_size
                p.down = "done"; p.emit = sp.on_end; p.wake = functools.partial(_notify, sp); p.bp = sp
            if p.bp is not None: p.push = p.q.appendleft; p.hooked = False
        p.conf = getattr(tr, "_tracer_config", None)
        # simple: nothing to decide per span, so _Fast may take the short way
        p.simple = p.bp is not None and p.down == "_shutdown" and p.rand and p.root and p.local and p.prov is None and p.probe is None \
            and not p.metered and (_INHERIT or not _RAND)
def _plan(tr):
    p = tr.__dict__["_turbo"] = _Plan(tr); return p

# ---------------------------------------------------------------- span
def _warn(m): _sdk.logger.warning(m)
_LZ = threading.RLock()      # re-entrant: building _parent builds the parent's _context
def _fork():
    global _LZ
    _LZ = threading.RLock()
if hasattr(os, "register_at_fork"): os.register_at_fork(after_in_child=_fork)
class TurboSpan(_sdk._Span):
    """An SDK span whose rarely used parts (context, events, links, lock) are only built when touched."""
    __new__ = object.__new__
    _record_exception = _set_status_on_exception = True
    _record_end_metrics = None; _ending_thread = None; _type_value = None; _sampler = None; _trace_config = None
    _drop = 0; _psid = 0; _ts = None; _rem = False; _pfl = None; _end_time = None; _odd = False; _up = None      # _pfl None: same flags as this span
    __hash__ = object.__hash__
    def __init__(self): pass
    def __getattr__(self, n):
        if n in ("_p", "_d", "_tid") or n[:2] == "__": raise AttributeError(n)
        p = self._p
        if n == "_status": return _UNSET
        if n == "_resource": return p.resource
        if n == "_instrumentation_scope": return p.scope
        if n == "_instrumentation_info": return p.info
        if n == "_span_processor": return p.proc
        if n == "_limits": return p.limits
        if n not in ("_context", "_parent", "_events", "_links", "_lock"): raise AttributeError(n)
        with _LZ:                            # built once even if two threads ask together
            try: return object.__getattribute__(self, n)
            except AttributeError: pass
            if n == "_context": v = SpanContext(self._tid, self._sid, False, TraceFlags(self._fl), self._ts)
            elif n == "_parent" and self._up is not None and (up := self._up()) is not None: v = up._context      # the parent's own object, as stock has it
            elif n == "_parent": v = SpanContext(self._tid, self._psid, self._rem, TraceFlags(self._fl if self._pfl is None else self._pfl), self._ts) if self._psid else None
            elif n == "_events": v = BoundedList(p.limits.max_events)
            elif n == "_links": v = BoundedList(p.limits.max_links)
            else: v = threading.Lock()
            if n == "_events" or n == "_links": self._odd = True        # odd: the encoder must look closer
            object.__setattr__(self, n, v); return v
    @property
    def _attributes(self):
        b = BoundedAttributes(self._p.limits.max_span_attributes, None, immutable=False)
        b._dict = self._d; b.dropped = self._drop; b._immutable = self._end_time is not None; return b
    @property
    def attributes(self): return MappingProxyType(self._d)
    @property
    def dropped_attributes(self): return self._drop
    def get_span_context(self): return self._context
    if hasattr(_sdk.Span, "_is_mutable"):
        def _is_mutable(self): return self._end_time is None or self._ending_thread == threading.get_ident()
    else:                                            # older SDKs freeze the span before _on_ending
        def _is_mutable(self): return self._end_time is None
    def is_recording(self): return self._end_time is None or self._is_mutable()
    def set_attribute(self, key, value):
        if self._end_time is not None and not self._is_mutable(): return _warn("Setting attribute on ended span.")
        d = self._d
        if type(value) in _PRIM and type(key) is str and key:
            if key in d: del d[key]
            elif len(d) >= 100: return self._slow({key: value}, True)
            d[key] = value
        else: self._slow({key: value}, True)
    def set_attributes(self, attributes):
        if self._end_time is not None and not self._is_mutable(): return _warn("Setting attribute on ended span.")
        d = self._d; n = len(attributes)
        if n and len(d) + n < 100 and _PRIM.issuperset(map(type, attributes.values())) and _STR.issuperset(map(type, attributes)) and "" not in attributes:
            for k, v in attributes.items():
                if k in d: del d[k]
                d[k] = v
        else: self._slow(attributes)
    def _slow(self, attributes, one=False):
        if self._end_time is not None and not self._is_mutable(): return _warn("Setting attribute on ended span.")
        with self._lock:
            b = self._attributes; b._immutable = False
            if _OD: b._dict = OrderedDict(self._d)      # SDK <= 1.24 evicts the oldest attribute when full
            if one or not hasattr(b, "_set_items"):
                for k, v in attributes.items(): b[k] = v
            else: b._set_items(attributes)
            self._d = dict(b._dict) if _OD else b._dict; self._drop = b.dropped
            if b.dropped: self._odd = True
    def set_status(self, *a, **k):
        self._odd = True
        return _sdk._Span.set_status(self, *a, **k)
    def _readable_span(self): return self
    def _claim(self):
        """True for exactly one caller, even when two threads end the span together."""
        try: del self._open
        except AttributeError: return False
        return True
    def end(self, end_time=None):
        if not self._claim(): return _warn("Calling end() on an ended span.")
        self._end_time = time_ns() if end_time is None else int(end_time)
        if self._record_end_metrics is not None: self._record_end_metrics()
        p = self._p; b = p.bp
        if b is not None:
            q = p.q
            if len(q) < p.maxq and not getattr(b, p.down):
                p.push(self)
                if len(q) >= p.thr: p.wake()
            else: p.emit(self)
        else:
            f = getattr(p.proc, "_on_ending", None)
            if f:
                self._ending_thread = threading.get_ident()
                try: f(self)
                finally: self._ending_thread = None
            p.proc.on_end(self)

_mk = TurboSpan.__new__
def _on_start(s, context=None): s._p.proc.on_start(s, parent_context=context)
def _start(tr, name, context, kind, attributes, start_time, cur):
    """A TurboSpan, or None when stock code must decide."""
    p = tr.__dict__.get("_turbo")
    if p is None or p.procs is not tr.span_processor._span_processors or p.sampler is not tr.sampler or p.resource is not tr.resource \
            or p.prov is not None and p.prov._tracer_configurator is not p.cfgf: p = _plan(tr)
    if start_time is not None and type(start_time) is not int: return None
    c = getattr(tr, "_tracer_config", None)
    if c is not None and not c.is_enabled: return None
    par = (cur if context is None else context).get(KEY)
    if type(par) is TurboSpan:
        if not p.local: return None
        tid = par._tid; pfl = par._fl; fl = pfl if _INHERIT or not _RAND else 3 if p.gen.is_trace_id_random() else 1; psid = par._sid; ts = par._ts; rem = False
    else:
        if par is not None: par = par.get_span_context() if isinstance(par, _t.Span) else None
        if par is not None and par.is_valid:
            tid = par.trace_id; pfl = fl = int(par.trace_flags); psid = par.span_id; ts = par.trace_state; rem = par.is_remote
            if not (p.always or fl & 1 and (p.remote if par.is_remote else p.local)) or not (p.local or p.remote): return None
            fl = 1 | (0 if not _RAND else fl & 2 if _INHERIT else 2 * p.gen.is_trace_id_random())
        else:
            if not p.root: return None
            psid = 0; ts = None; rem = False; pfl = 0
            if p.rand: tid = _bits(128) or p.gen.generate_trace_id(); fl = 3 if _RAND else 1
            else: tid = p.gen.generate_trace_id(); fl = 3 if _RAND and p.gen.is_trace_id_random() else 1
    s = _mk(TurboSpan)
    if type(par) is TurboSpan: s._up = _ref(par)       # weak: a queued child must not keep its ancestors alive
    elif psid: s._parent = par
    s._p = p; s._name = name; s._kind = kind; s._tid = tid; s._fl = fl
    if psid:
        s._psid = psid; s._ts = ts; s._rem = rem; s._pfl = pfl
        if ts or rem: s._odd = True
    s._sid = p.rand and _bits(64) or p.gen.generate_span_id()
    s._end_time = None
    s._open = True
    if attributes:
        if len(attributes) < 100 and _PRIM.issuperset(map(type, attributes.values())) and _STR.issuperset(map(type, attributes)) and "" not in attributes:
            s._d = dict(attributes)
        else: s._d = {}; s._slow(attributes)
    else: s._d = {}
    if p.probe is not None and p.probe._real_instrument is not None: p.probe = None; p.metered = True
    if p.metered: s._record_end_metrics = p.tm.start_span(s._parent, _s.Decision.RECORD_AND_SAMPLE)
    s._start_time = time_ns() if start_time is None else start_time
    if p.bp is None: _on_start(s, context)
    return s

def start_span(self, name, context=None, kind=_INTERNAL, attributes=None, links=(), start_time=None,
               record_exception=True, set_status_on_exception=True, **kw):
    if not links and not kw:
        s = _start(self, name, context, kind, attributes, start_time, _CV.get())
        if s is not None:
            if not record_exception: s._record_exception = False
            if not set_status_on_exception: s._set_status_on_exception = False
            return s
    return _stock_start(self, name, context, kind, attributes, links, start_time, record_exception, set_status_on_exception, **kw)

class _Current:
    """start_as_current_span's return value: a context manager, and a decorator for sync and async functions."""
    __slots__ = ("t", "a", "s", "k", "g")
    def __enter__(self):
        t = self.t; a = self.a
        if type(t) is not _sdk.Tracer:
            if type(t) is _t.ProxyTracer: t = t._tracer
            if type(t) is not _sdk.Tracer:
                self.g = g = type(t).start_as_current_span(t, a[0], *a[1:9], **a[9]); self.s = None; return g.__enter__()
        cur = _CV.get()
        s = None if a[4] or a[9] else _start(t, a[0], a[1], a[2], a[3], a[5], cur)
        if s is None: s = _stock_start(t, *a[:8], **a[9])
        elif not (a[6] and a[7]): s._record_exception = a[6]; s._set_status_on_exception = a[7]
        self.s = s
        self.k = _CV.set(Context({**cur, KEY: s}))
        return s
    def __exit__(self, et, e, tb):
        s = self.s
        if s is None: return self.g.__exit__(et, e, tb)
        try: _CV.reset(self.k)
        except Exception: _c.logger.exception("Failed to detach context")
        if e is not None and isinstance(e, _EXC):
            try:
                if s.is_recording():
                    if self.a[6]: s.record_exception(e)
                    if self.a[7]: s.set_status(Status(StatusCode.ERROR, f"{type(e).__name__}: {e}"))
            finally:
                if self.a[8]: s.end()
        elif self.a[8]: s.end()
        return False
    def _again(self):
        c = _new(_Current); c.t = self.t; c.a = self.a; return c
    def __call__(self, func):
        if _dec is not None and (inspect.iscoroutinefunction(func) or asyncio.iscoroutinefunction(func)):
            @functools.wraps(func)
            async def w(*a, **k):
                with self._again(): return await func(*a, **k)
        else:
            @functools.wraps(func)
            def w(*a, **k):
                with self._again(): return func(*a, **k)
        return w
_NOKW = {}
_Tracer = _sdk.Tracer; _ROOTFL = 3 if _RAND else 1
class _Fast(_Current):
    """_Current for start_as_current_span(name[, kind=][, attributes=]) on an ordinary tracer: the same steps, without the detours."""
    __slots__ = ("n", "i", "d")
    def _full(self): self.a = (self.n, None, self.i, self.d, (), None, True, True, True, _NOKW)
    def _again(self): c = _new(_Fast); c.t = self.t; c.n = self.n; c.i = self.i; c.d = self.d; return c
    def __enter__(self):
        t = self.t; cur = _CV.get()
        try: p = t._turbo
        except AttributeError: p = _plan(t)
        if not p.simple or p.procs is not t.span_processor._span_processors or p.sampler is not t.sampler or p.resource is not t.resource \
                or p.conf is not None and not t._tracer_config.is_enabled:
            self._full(); return _Current.__enter__(self)
        par = cur.get(KEY); s = _new(TurboSpan)
        if type(par) is TurboSpan:
            s._tid = par._tid; s._fl = par._fl; s._psid = par._sid; s._up = _ref(par)
            if par._ts is not None:
                s._ts = par._ts
                if par._ts: s._odd = True
        elif par is None: s._tid = _bits(128) or p.gen.generate_trace_id(); s._fl = _ROOTFL
        else: self._full(); return _Current.__enter__(self)
        s._p = p; s._name = self.n; s._kind = self.i; s._sid = _bits(64) or p.gen.generate_span_id(); s._open = True; a = self.d
        if not a: s._d = {}
        elif len(a) < 100 and _PRIM.issuperset(map(type, a.values())) and _STR.issuperset(map(type, a)) and "" not in a: s._d = dict(a)
        else: s._d = {}; s._slow(a)
        self.s = s
        self.k = _CV.set(Context({KEY: s} if len(cur) < 2 and (par is not None or not cur) else {**cur, KEY: s}))
        s._start_time = time_ns(); return s
    def __exit__(self, et, e, tb):
        s = self.s
        if e is not None or s is None or not (p := s._p if type(s) is TurboSpan else _SLOW).simple:
            if s is not None: self._full()
            return _Current.__exit__(self, et, e, tb)
        try: _CV.reset(self.k)
        except Exception: _c.logger.exception("Failed to detach context")
        try: del s._open
        except AttributeError: _warn("Calling end() on an ended span."); return False
        s._end_time = time_ns(); n = len(p.q)
        if n < p.maxq and not p.bp._shutdown:
            p.push(s); n -= p.thr - 1
            if n >= 0 and not n & 63: p.wake()          # on crossing the threshold, then every 64 spans while the worker is busy
        else: p.emit(s)
        return False
class _SLOW: simple = False
def _general(self, name, context=None, kind=_INTERNAL, attributes=None, links=(), start_time=None,
             record_exception=True, set_status_on_exception=True, end_on_exit=True, **kw):
    c = _new(_Current); c.t = self
    c.a = (name, context, kind, attributes, links, start_time, record_exception, set_status_on_exception, end_on_exit, kw)
    return c
def start_as_current_span(self, name, *a, attributes=None, kind=_INTERNAL, **kw):
    if a or kw or type(self) is not _Tracer:
        if attributes is not None: kw["attributes"] = attributes
        if kind is not _INTERNAL: kw["kind"] = kind
        return _general(self, name, *a, **kw)
    c = _new(_Fast); c.t = self; c.n = name; c.i = kind; c.d = attributes; return c
try: start_as_current_span.__signature__ = inspect.signature(_sdk.Tracer.start_as_current_span)
except (TypeError, ValueError): pass

# ---------------------------------------------------------------- install
import contextlib
_OURS = (os.path.dirname(os.path.dirname(_sdk.__file__)) + os.sep, os.path.dirname(_t.__file__) + os.sep, os.path.join(os.path.dirname(os.path.dirname(_t.__file__)), "util") + os.sep,
         os.path.dirname(_c.__file__) + os.sep, contextlib.__file__, os.path.dirname(__file__) + os.sep)
_BYPASSED = ((_sdk.Span, ("set_attribute", "set_attributes", "end", "is_recording", "get_span_context")), (_sdk.Tracer, ("start_span", "start_as_current_span")),
             (_t, ("use_span",)), (_c, ("attach", "detach")), (ContextVarsRuntimeContext, ("attach", "detach")), (_x.BatchSpanProcessor, ("on_end",)))
def foreign():
    """SDK functions that some other code has replaced. The fast paths do not call these, so the replacement would be skipped."""
    out = []
    for o, names in _BYPASSED:
        for n in names:
            f = getattr(o, n, None)
            if f is None: continue
            c = getattr(f, "__code__", None) if inspect.isfunction(f) else None
            if c is None or not c.co_filename.startswith(_OURS): out.append(f"{o.__name__}.{n}")
    if _CV is not None and getattr(_c._RUNTIME_CONTEXT, "_current_context", None) is not _CV: out.append("context._RUNTIME_CONTEXT")      # e.g. ddtrace loaded after install()
    return out
def apply(patch, tune):
    global _CV
    _c.get_current()                            # old APIs create the runtime context on first use
    rt = _c._RUNTIME_CONTEXT
    if type(rt) is not ContextVarsRuntimeContext: raise RuntimeError("custom OpenTelemetry runtime context")
    bad = foreign()
    if bad: raise RuntimeError("already patched by other code: " + ", ".join(bad))
    _CV = rt._current_context
    patch(_sdk.Tracer, "start_span", start_span)
    patch(_sdk.Tracer, "start_as_current_span", start_as_current_span)
    patch(_t.ProxyTracer, "start_as_current_span", start_as_current_span)
    # Spans now arrive faster than the default 2048-span queue can drain, so give it room unless a size was chosen. Requests keep their size.
    init = _x.BatchSpanProcessor.__dict__["__init__"]
    db = getattr(_x.BatchSpanProcessor, "_default_max_export_batch_size", lambda: 512)
    @functools.wraps(init)
    def __init__(self, span_exporter, max_queue_size=None, schedule_delay_millis=None, max_export_batch_size=None, *a, **k):
        if max_queue_size is None and not os.environ.get("OTEL_BSP_MAX_QUEUE_SIZE", "").strip(): max_queue_size = 16384
        if tune: max_export_batch_size = max(max_export_batch_size or db(), 2048); max_queue_size = max(max_queue_size or 0, 16384)
        init(self, span_exporter, max_queue_size, schedule_delay_millis, max_export_batch_size, *a, **k)
    patch(_x.BatchSpanProcessor, "__init__", __init__)

def self_check():
    """Open and close a few spans on a private provider; any surprise aborts the installation."""
    seen = []
    class P(_sdk.SpanProcessor):
        def on_end(self, span): seen.append(span)
    p = _sdk.TracerProvider(sampler=_s.ALWAYS_ON, shutdown_on_exit=False, resource=_sdk.Resource({})); p.add_span_processor(P()); t = p.get_tracer("turbo_otel")
    before = _CV.get()
    with t.start_as_current_span("a", context=Context()) as a:
        a.set_attribute("k", 1)
        with t.start_as_current_span("b") as b: assert _t.get_current_span() is b
        assert _t.get_current_span() is a
        x = t.start_span("c", attributes={"k": "v"}); x.end()
    assert _CV.get() is before
    assert [s.name for s in seen] == ["b", "c", "a"] and all(type(s) is TurboSpan for s in seen), "unexpected spans"
    assert a.parent is None and b.parent.span_id == x.parent.span_id == a.get_span_context().span_id and b.context.trace_id == a.context.trace_id
    assert dict(a.attributes) == {"k": 1} and dict(x.attributes) == {"k": "v"} and a.start_time <= b.start_time <= b.end_time <= a.end_time
