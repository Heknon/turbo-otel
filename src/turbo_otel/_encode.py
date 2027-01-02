"""Hand-written OTLP protobuf for ordinary spans and log records. Anything unusual goes to the stock encoder."""
import importlib, inspect, logging, struct, sys
from opentelemetry.exporter.otlp.proto.common._internal import _encode_instrumentation_scope, _encode_resource
from opentelemetry.exporter.otlp.proto.common._internal import trace_encoder as TE
from opentelemetry.sdk.trace import TracerProvider
from . import _send
from opentelemetry.trace import StatusCode
_log = logging.getLogger("turbo_otel")
_UNSET = StatusCode.UNSET

def vi(n):
    if n < 128: return bytes((n,))
    o = bytearray()
    while n > 127: o.append(n & 127 | 128); n >>= 7
    o.append(n); return bytes(o)
V = [vi(i) for i in range(16384)]
def ln(n): return V[n] if n < 16384 else vi(n)
def F(tag, b): return tag + ln(len(b)) + b
_dbl = struct.Struct("<Bd").pack; _t2 = struct.Struct("<BQBQ").pack; _t1 = struct.Struct("<BQ").pack
_ids = struct.Struct(">HQHQ").pack; _root = struct.Struct(">HQ").pack; _u32 = struct.Struct("<BI").pack

class Keys(dict):
    """attribute key -> (tag, key field + value tag, its length, small cache of encoded string values)"""
    def __init__(self, tag): self.tag = tag
    def __missing__(self, k):
        b = k.encode(); L = ln(len(b)); r = (self.tag, b"\x0a" + L + b + b"\x12", len(b) + len(L) + 2, {})
        if len(self) < 4096: self[k] = r
        return r
VC = [bytes((i & 127 | 128, i >> 7 | 128)) for i in range(16384)]          # the same two bytes, with more to follow
def num(v):
    """varint of a signed 64-bit int"""
    return V[v] if 0 <= v < 16384 else VC[v & 16383] + V[v >> 14] if 0 < v < 1 << 28 else vi(v if v >= 0 else v + (1 << 64))

# A span or log "shape" is its attribute names in order. Loops produce the same few shapes millions of times, so after WARM sightings a
# shape gets its own unrolled encoder, generated here. The generated source holds only numbered names, never user text.
WARM = 24; MAX_SHAPES = 256
class _Pre(dict):
    """payload length -> everything that precedes the payload bytes of one attribute"""
    __slots__ = ("tag", "kb", "kl", "inner")
    def __missing__(self, n):
        v = self.inner(n); L = len(v) + n; q = ln(L); r = self.tag + ln(self.kl + len(q) + L) + self.kb + q + v
        if len(self) < 1024: self[n] = r
        return r
def _pre(tag, kb, kl, inner): p = _Pre(); p.tag = tag; p.kb = kb; p.kl = kl; p.inner = inner; return p
def _compile(keys, table):
    ns = {"J": b"".join, "V": V, "VC": VC, "vi": vi, "D": struct.Struct("<d").pack}; o = ["def enc(d,a,b,c,e,f,z):"]
    if keys:
        o += [" global " + ",".join(f"m{i}" for i in range(len(keys))), " " + "".join(f"v{i}," for i in range(len(keys))) + "=d.values()"]
    for i, k in enumerate(keys):
        tag, kb, kl, _ = table[k]
        ns[f"S{i}"] = _pre(tag, kb, kl, lambda n: b"\x0a" + ln(n)); ns[f"I{i}"] = _pre(tag, kb, kl, lambda n: b"\x18"); ns[f"F{i}"] = _pre(tag, kb, kl, lambda n: b"\x21")[8]
        B = _pre(tag, kb, kl, lambda n: b"\x10")[1]; ns[f"T{i}"] = B + b"\x01"; ns[f"N{i}"] = B + b"\x00"; ns[f"m{i}"] = (ns, b"")
        o += [f" q=m{i}", f" if v{i} is q[0]: x{i}=q[1]", " else:", f"  t=type(v{i})",              # q pairs value and bytes, so threads cannot mix them
              "  if t is str:", f"   y=v{i}.encode();n=len(y);x{i}=S{i}[n]+y", f"   if n<512: m{i}=(v{i},x{i})",
              "  elif t is int:", f"   if 0<=v{i}<16384: y=V[v{i}]", f"   elif 0<v{i}<268435456: y=VC[v{i}&16383]+V[v{i}>>14]",
              f"   elif -9223372036854775808<=v{i}<9223372036854775808: y=vi(v{i}&18446744073709551615)", "   else: return None", f"   x{i}=I{i}[len(y)]+y",
              f"  elif t is float: x{i}=F{i}+D(v{i})", f"  elif t is bool: x{i}=T{i} if v{i} else N{i}", "  else: return None"]
    o.append(" return J((a,b,c,e,f," + "".join(f"x{i}," for i in range(len(keys))) + "z))")
    exec(compile("\n".join(o), "<turbo_otel shape>", "exec"), ns); return ns["enc"]
class Shapes(dict):
    """attribute names -> compiled encoder; counts sightings first"""
    def __init__(self, table): self.table = table; self.seen = {}
    def __missing__(self, k):
        n = self.seen.get(k, 0) + 1
        if n < WARM or len(self) >= MAX_SHAPES or len(k) > 64:
            if len(self.seen) < 4096 or n > 1: self.seen[k] = n
            return None
        self.seen.pop(k, None); f = self[k] = _compile(k, self.table); return f

def attrs(o, items, keys):
    """Append encoded attributes to o. False when a value needs the stock encoder."""
    for k, v in items:
        tag, kb, kl, c = keys[k]; t = type(v)
        if t is str:
            b = c.get(v)
            if b is None:
                e = v.encode(); e = b"\x0a" + ln(len(e)) + e; L = ln(len(e)); b = tag + ln(kl + len(L) + len(e)) + kb + L + e
                if len(c) < 128 and len(e) < 256: c[v] = b
            o.append(b); continue
        if t is int:
            if -(1 << 63) <= v < 1 << 63: e = b"\x18" + num(v)
            else: return False
        elif t is float: e = _dbl(0x21, v)
        elif t is bool: e = b"\x10\x01" if v else b"\x10\x00"
        else: return False
        L = V[len(e)]; o.append(tag + ln(kl + 1 + len(e)) + kb + L + e)
    return True

# -------------------------------------------------------------- spans
SK = Keys(b"\x4a"); SS = Shapes(SK); _heads = {}
_FLAGS = "flags=" in inspect.getsource(TE._encode_span)      # sent since 1.25
_TAIL = b"\x7a\x00" + (b"\x85\x01\x00\x01\x00\x00" if _FLAGS else b""); _TAILR = b"\x7a\x00" + (b"\x85\x01\x00\x03\x00\x00" if _FLAGS else b"")
def _head(n, k):
    b = n.encode(); r = (b"\x2a" + ln(len(b)) + b if b else b"") + b"\x30" + V[TE._SPAN_KIND_MAP[k]]
    if len(_heads) < 4096: _heads[n, k] = r
    return r
def turbo_span(s):
    """TurboSpan (pure-Python layout) -> bytes or None."""
    g = s.__dict__
    if "_events" in g and len(g["_events"]) or "_links" in g and len(g["_links"]) or "_status" in g or "_drop" in g or s._ts: return None      # an empty _events only means someone looked
    ps = s._psid; k = s._name, s._kind; d = s._d
    a = s._tid.to_bytes(16, "big"); b = _ids(0x1208, s._sid, 0x2208, ps) if ps else _root(0x1208, s._sid)
    h = _heads.get(k) or _head(*k); t = _t2(0x39, s._start_time, 0x41, s._end_time); z = _TAILR if s._rem else _TAIL
    f = SS[(*d,)]
    if f is not None: return f(d, b"\x0a\x10", a, b, h, t, z)
    o = [b"\x0a\x10", a, b, h, t]
    if not attrs(o, d.items(), SK): return None
    o.append(z); return b"".join(o)
def sdk_span(s):
    """Stock ReadableSpan -> bytes or None."""
    c = s._context; p = s._parent; st = s._status; at = s._attributes
    if s._events or s._links or c.trace_state or st.status_code is not _UNSET or st.description \
       or s.dropped_attributes or s.dropped_events or s.dropped_links: return None
    k = s._name, s._kind
    o = [b"\x0a\x10", c.trace_id.to_bytes(16, "big"), _ids(0x1208, c.span_id, 0x2208, p.span_id) if p else _root(0x1208, c.span_id),
         _heads.get(k) or _head(*k), _t2(0x39, s._start_time, 0x41, s._end_time)]
    if at and not attrs(o, at.items(), SK): return None
    o.append(_TAILR if p and p.is_remote else _TAIL); return b"".join(o)
class _Raw:
    """What the HTTP exporters need from a protobuf message."""
    __slots__ = ("b",)
    def __init__(self, b): self.b = b
    def SerializeToString(self, **_): return self.b
    SerializePartialToString = SerializeToString
_bad = [0]
def _one(stock, x, what):
    """Stock encoding of one item. An item stock cannot encode is dropped alone; stock would lose its whole batch."""
    try: return F(b"\x12", stock(x).SerializeToString())
    except Exception as e:
        _bad[0] += 1
        if _bad[0] <= 10 or _bad[0] % 1000 == 0: _log.warning("dropped one %s that OTLP cannot encode (%d so far): %r", what, _bad[0], e)
        return b""
def _src(f): return inspect.getsource(f)
def _group(groups, r):
    """Scope table for this Resource. Keyed by identity because Resource.__hash__ is a json.dumps(); equal ones still merge, as in stock."""
    g = groups.get(id(r))
    if g is None:
        for h in groups.values():
            if h[0] == r: return h[1]
        g = groups[id(r)] = (r, {})
    return g[1]
_RC = {}
def _cached(x, encode):
    """Resource and scope are immutable: encode each once. Holds a reference, so the id stays valid."""
    c = _RC.get(id(x))
    if c is None:
        c = (x, F(b"\x0a", encode(x).SerializeToString()))
        if len(_RC) < 512: _RC[id(x)] = c
    return c[1]
def _wrap(groups, scope_url, res_url):
    req = []
    for r, scopes in groups.values():
        rs = [_cached(r, _encode_resource)]
        for sc, L in scopes.items():
            L.insert(0, _cached(sc, _encode_instrumentation_scope))
            if scope_url and sc and sc.schema_url: L.append(F(b"\x1a", sc.schema_url.encode()))
            x = b"".join(L); rs += (b"\x12", ln(len(x)), x)
        if res_url and r.schema_url: rs.append(F(b"\x1a", r.schema_url.encode()))
        req.append(F(b"\x0a", b"".join(rs)))
    return b"".join(req)
_S = _src(TE._encode_resource_spans); _SU, _SR = "schema_url=sdk_instrumentation" in _S, "schema_url=sdk_resource" in _S
def spans_bytes(spans):
    from ._core import TurboSpan
    groups = {}; last = lt = ln_ = lk = None; b16 = h = None; put = None; shape = SS.__getitem__; ids = _ids; t2 = _t2; tail = _TAIL
    for s in spans:
        if type(s) is TurboSpan and not s._odd:                 # ordinary span: attributes, name, ids and times only
            try:
                g = s._p
                if g is not last: put = _group(groups, g.resource).setdefault(g.scope, []).append; last = g
                t = s._tid
                if t is not lt: b16 = b"\x0a\x10" + t.to_bytes(16, "big"); lt = t            # children share their parent's trace id object
                n = s._name; k = s._kind
                if n is not ln_ or k is not lk: h = _heads.get((n, k)) or _head(n, k); ln_ = n; lk = k
                d = s._d; ps = s._psid; f = shape((*d,)); i = ids(0x1208, s._sid, 0x2208, ps) if ps else _root(0x1208, s._sid); t = t2(0x39, s._start_time, 0x41, s._end_time)
                if f is not None: b = f(d, b16, i, h, t, b"", tail)
                else:
                    b = [b16, i, h, t]; b = b"".join(b) + b"".join(x) + tail if attrs(x := [], d.items(), SK) else None
                if b is not None: n = len(b); put(b"\x12"); put(V[n] if n < 16384 else vi(n)); put(b); continue
            except Exception: pass
            ln_ = lt = None
        try: b = turbo_span(s) if type(s) is TurboSpan else sdk_span(s)
        except Exception: b = None
        b = _one(TE._encode_span, s, "span") if b is None else F(b"\x12", b)
        _group(groups, s.resource).setdefault(s.instrumentation_scope, []).append(b); last = None
    return _wrap(groups, _SU, _SR)
# -------------------------------------------------------------- logs
LE = None
for _m in ("log_encoder", "_log_encoder"):
    try: LE = importlib.import_module("opentelemetry.exporter.otlp.proto.common._internal." + _m); break
    except ImportError: pass
if LE:
    _L = _src(LE._encode_log); _LR = _src(LE._encode_resource_logs)
    _OBS = "observed_time_unix_nano" in _L; _EVT = "event_name" in _L; _ZERO = "== 0" in _L
    _LU, _LRU = "schema_url=sdk_instrumentation" in _LR, "schema_url=sdk_resource" in _LR
LK = Keys(b"\x32"); LS = Shapes(LK)
def log_record(x):
    r = x.log_record; sev = r.severity_number; body = r.body; at = r.attributes; ts = r.timestamp; tid = r.trace_id; sid = r.span_id
    if type(body) is not str or tid is None or sid is None or getattr(x, "dropped_attributes", 0) or getattr(r, "dropped_attributes", 0): return None
    o = []
    if ts: o.append(_t1(0x09, ts))
    if sev is not None:
        sev = sev.value
        if sev: o.append(b"\x10" + V[sev])
    t = r.severity_text
    if t: o.append(F(b"\x1a", t.encode()))
    e = body.encode(); o.append(F(b"\x2a", b"\x0a" + ln(len(e)) + e))
    f = None; n = 0
    if at:
        at = getattr(at, "_dict", at); f = LS[(*at,)]
        if f is not None: n = len(o)
        elif not attrs(o, at.items(), LK): return None
    fl = int(r.trace_flags or 0)
    if fl: o.append(_u32(0x45, fl))
    if tid or not _ZERO: o.append(b"\x4a\x10" + tid.to_bytes(16, "big"))
    if sid or not _ZERO: o.append(b"\x52\x08" + sid.to_bytes(8, "big"))
    if _OBS and r.observed_timestamp: o.append(_t1(0x59, r.observed_timestamp))
    if _EVT and r.event_name: o.append(F(b"\x62", r.event_name.encode()))
    return b"".join(o) if f is None else f(at, b"".join(o[:n]), b"", b"", b"", b"", b"".join(o[n:]))
def logs_bytes(batch):
    groups = {}
    for x in batch:
        try: b = log_record(x)
        except Exception: b = None
        b = _one(LE._encode_log, x, "log record") if b is None else b"\x12" + ln(len(b)) + b
        r = x.resource if hasattr(x, "resource") else x.log_record.resource
        _group(groups, r).setdefault(x.instrumentation_scope, []).append(b)
    return _wrap(groups, _LU, _LRU)

# -------------------------------------------------------------- guard and patching
class Guarded:
    """Fast encoder that must agree with stock on the first items it sees, or it is switched off for good."""
    CHECK = 32
    def __init__(self, name, fast, stock, message):
        self.name = name; self.fast = fast; self.stock = stock; self.message = message; self.state = "unverified"
    def _verify(self, items):
        head = list(items)[:self.CHECK]
        try: want = self.stock(head)
        except Exception: return               # stock cannot encode this sample; try again on the next batch
        try: ok = self.message.FromString(self.fast(head)).SerializeToString() == want.SerializeToString()   # bytes: == ignores unknown fields
        except Exception: ok = False
        self.state = "fast" if ok else "stock"
        if not ok: _log.error("turbo_otel %s encoder disagrees with stock OpenTelemetry; using stock from now on", self.name)
    def bytes(self, items):
        if self.state == "unverified": self._verify(items)
        return None if self.state == "stock" else self.fast(items)
    def http(self, items):
        b = self.bytes(items); return self.stock(items) if b is None else _Raw(b)
    def grpc(self, items):
        b = self.bytes(items); return self.stock(items) if b is None else self.message.FromString(b)
_G = {}
def states(): return {k: g.state for k, g in _G.items()}
_MODS = (("http.trace_exporter", "encode_spans", "spans"), ("grpc.trace_exporter", "encode_spans", "spans"),
         ("http.log_exporter", "encode_logs", "logs"), ("http._log_exporter", "encode_logs", "logs"),
         ("grpc.log_exporter", "encode_logs", "logs"), ("grpc._log_exporter", "encode_logs", "logs"))
def apply(patch, direct=True):
    from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
    _G.clear(); _G["spans"] = Guarded("span", spans_bytes, TE.encode_spans, ExportTraceServiceRequest)
    if LE:
        from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
        _G["logs"] = Guarded("log", logs_bytes, LE.encode_logs, ExportLogsServiceRequest)
    def adopt():
        """Patch the exporter modules that are loaded. Never imports one: grpc alone costs ~100 ms."""
        for m, name, g in _MODS:
            mod = sys.modules.get("opentelemetry.exporter.otlp.proto." + m); g = _G.get(g)
            if mod is None or g is None: continue
            cur = mod.__dict__.get(name)
            if cur is not None and getattr(cur, "__self__", None) is not g: patch(mod, name, g.http if m[:4] == "http" else g.grpc)
    adopt()
    def hook(cls, name):
        old = cls.__dict__[name]
        def f(self, *a, **k):
            try:
                adopt()
                if direct: _send.adopt(a[0] if a else next(iter(k.values())))
            except Exception: _log.exception("turbo_otel could not patch an exporter; it stays on stock")
            return old(self, *a, **k)
        f.__name__ = name; f.__doc__ = old.__doc__; f.__wrapped__ = old; patch(cls, name, f)
    hook(TracerProvider, "add_span_processor")
    for m in ("opentelemetry.sdk.logs", "opentelemetry.sdk._logs"):
        P = getattr(sys.modules.get(m) or _try(m), "LoggerProvider", None)
        if P is not None:
            if "add_log_record_processor" in P.__dict__: hook(P, "add_log_record_processor")
            break
def _try(m):
    try: return importlib.import_module(m)
    except ImportError: return None
