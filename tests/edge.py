"""Production edge cases against real HTTP and gRPC servers. Each case runs in its own process; usage: edge.py [case]"""
import os, subprocess, sys
CASES = []
def case(f): CASES.append(f); return f
E0 = dict(PYTHONWARNINGS="ignore", TURBO_OTEL_ALLOW_UNTESTED="1", OTEL_EXPORTER_OTLP_TIMEOUT="10")

def servers(fail_first=0):
    import threading, http.server
    from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest as T
    from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest as L
    class S: spans = []; logs = []; posts = 0; left = fail_first
    class H(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def do_POST(s):
            b = s.rfile.read(int(s.headers["content-length"])); S.posts += 1; code = 200
            if S.left > 0: S.left -= 1; code = 503
            elif s.path.endswith("logs"): S.logs += [x for r in L.FromString(b).resource_logs for q in r.scope_logs for x in q.log_records]
            else: S.spans += [x for r in T.FromString(b).resource_spans for q in r.scope_spans for x in q.spans]
            s.send_response(code); s.send_header("Content-Length", "0"); s.end_headers()
        def log_message(s, *a): pass
    h = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H); threading.Thread(target=h.serve_forever, daemon=True).start()
    S.url = f"http://127.0.0.1:{h.server_port}/v1/"; return S
def http_provider(S, **k):
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    p = TracerProvider(shutdown_on_exit=False); p.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=S.url + "traces"), **k)); return p
def on(**k):
    import turbo_otel; assert turbo_otel.install(strict=True, **k); return turbo_otel

@case
def http_end_to_end():
    m = on(); S = servers(); p = http_provider(S); t = p.get_tracer("x")
    for i in range(1500):
        with t.start_as_current_span("r") as s: s.set_attribute("i", i)
    p.shutdown(); assert sorted(x.attributes[0].value.int_value for x in S.spans) == list(range(1500)), len(S.spans); assert m.status()["encoders"]["spans"] == "fast"
@case
def install_after_provider_and_exporter():
    S = servers(); p = http_provider(S); t = p.get_tracer("x"); m = on()
    for i in range(700):
        with t.start_as_current_span("r"): pass
    p.shutdown(); assert len(S.spans) == 700; assert m.status()["encoders"]["spans"] == "fast"
@case
def grpc_traces():
    import grpc; from concurrent import futures
    from opentelemetry.proto.collector.trace.v1 import trace_service_pb2 as pb, trace_service_pb2_grpc as g
    got = []
    class V(g.TraceServiceServicer):
        def Export(s, rq, c): got.extend(x for r in rq.resource_spans for q in r.scope_spans for x in q.spans); return pb.ExportTraceServiceResponse()
    sv = grpc.server(futures.ThreadPoolExecutor(2)); g.add_TraceServiceServicer_to_server(V(), sv); port = sv.add_insecure_port("127.0.0.1:0"); sv.start()
    m = on()
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    p = TracerProvider(shutdown_on_exit=False); p.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=f"127.0.0.1:{port}", insecure=True))); t = p.get_tracer("x")
    for i in range(1500):
        with t.start_as_current_span("ר") as s: s.set_attribute("i", i)
    p.force_flush(); p.shutdown(); assert sorted(x.attributes[0].value.int_value for x in got) == list(range(1500)), len(got); assert m.status()["encoders"]["spans"] == "fast"; sv.stop(0)
@case
def collector_outage_then_recovery():
    on(); S = servers(fail_first=2); p = http_provider(S); t = p.get_tracer("x")
    for i in range(300):
        with t.start_as_current_span("r"): pass
    p.force_flush(); p.shutdown(); assert len({x.span_id for x in S.spans}) == len(S.spans) == 300, len(S.spans); assert S.posts >= 3
@case
def one_bad_span_does_not_lose_the_batch():
    on(); S = servers(); p = http_provider(S); t = p.get_tracer("x")
    for i in range(200):
        with t.start_as_current_span("bad \ud800" if i == 100 else "ok") as s: s.set_attribute("i", i)
    p.shutdown(); assert len(S.spans) == 199, len(S.spans)
@case
def double_end_exports_once():
    import threading; on(); S = servers(); p = http_provider(S); t = p.get_tracer("x"); sys.setswitchinterval(1e-6); N = 400
    for i in range(N):
        s = t.start_span("r"); b = threading.Barrier(4)
        def f(): b.wait(); s.end()
        T = [threading.Thread(target=f) for _ in range(4)]; [x.start() for x in T]; [x.join() for x in T]
    p.shutdown(); assert len(S.spans) == N, len(S.spans)
@case
def shared_span_from_many_threads():
    import threading; on(); S = servers(); p = http_provider(S); t = p.get_tracer("x"); sys.setswitchinterval(1e-6)
    for _ in range(60):
        with t.start_as_current_span("r") as s:
            def f(k):
                for i in range(20): s.set_attribute(f"k{k}", i); s.add_event("e")
            T = [threading.Thread(target=f, args=(k,)) for k in range(6)]; [x.start() for x in T]
        [x.join() for x in T]                                  # some writes land after end(): must be ignored, not crash
    p.shutdown(); assert len(S.spans) == 60
@case
def uninstall_mid_span_and_reinstall():
    from opentelemetry.sdk import trace as st; from opentelemetry import trace as at
    orig = {(c, n): c.__dict__[n] for c, n in ((st.Tracer, "start_span"), (st.Tracer, "start_as_current_span"), (at.ProxyTracer, "start_as_current_span"), (st.TracerProvider, "add_span_processor"))}
    m = on(); S = servers(); p = http_provider(S); t = p.get_tracer("x"); n = 0
    for _ in range(3):
        with t.start_as_current_span("open") as a:
            m.uninstall(); assert all(c.__dict__[k] is v for (c, k), v in orig.items()), "not restored"; assert not m.status()["active"]
            with t.start_as_current_span("stock") as b: assert type(b).__name__ == "_Span" and b.parent.span_id == a.context.span_id
            m.install(strict=True)
            with t.start_as_current_span("turbo") as c: assert type(c).__name__ == "TurboSpan" and c.parent.span_id == a.context.span_id
        n += 3
    p.shutdown(); assert len(S.spans) == n, len(S.spans)
@case
def refuses_and_restores():
    import logging; from opentelemetry.sdk import trace as st; import turbo_otel as m
    before = dict(st.Tracer.__dict__); seen = []
    class H(logging.Handler):
        def emit(s, r): seen.append(r.getMessage())
    logging.getLogger("turbo_otel").addHandler(H())
    def stock(): return dict(st.Tracer.__dict__) == before
    os.environ["TURBO_OTEL"] = "off"; assert m.install() is False and "TURBO_OTEL" in m.status()["reason"] and stock(); del os.environ["TURBO_OTEL"]
    from turbo_otel import _tested; keep = _tested.TESTED; _tested.TESTED = frozenset({"0.0"}); os.environ["TURBO_OTEL_ALLOW_UNTESTED"] = "0"; os.environ["TURBO_OTEL_ONLY_TESTED"] = "1"
    assert m.install() is False and "tested list" in m.status()["reason"] and stock(); os.environ["TURBO_OTEL_ALLOW_UNTESTED"] = "1"; _tested.TESTED = keep
    from turbo_otel import _core; sc = _core.self_check
    def bad(): raise AssertionError("simulated")
    _core.self_check = bad; assert m.install() is False and "simulated" in m.status()["reason"] and stock(), "partial patch left behind"; _core.self_check = sc
    assert len(seen) == 3 and m.install() and not stock(); m.uninstall(); assert stock()
@case
def wrong_encoder_is_caught():
    m = on(); from turbo_otel import _encode as e; g = e._G["spans"]; good = g.fast; g.fast = lambda s: good(s).replace(b"row", b"r0w")
    S = servers(); p = http_provider(S); t = p.get_tracer("x")
    for i in range(50):
        with t.start_as_current_span("row"): pass
    p.shutdown(); assert m.status()["encoders"]["spans"] == "stock" and {x.name for x in S.spans} == {"row"} and len(S.spans) == 50
@case
def fork_child_exports():
    on(); S = servers(); p = http_provider(S); t = p.get_tracer("x")
    with t.start_as_current_span("parent"): pass
    p.force_flush(); pid = os.fork()
    if not pid:
        for i in range(700):
            with t.start_as_current_span("child"): pass
        p.force_flush(); os._exit(0)
    assert os.waitpid(pid, 0)[1] == 0
    with t.start_as_current_span("parent"): pass
    p.shutdown(); n = [x.name for x in S.spans]; assert n.count("child") == 700 and n.count("parent") == 2, len(n)
@case
def queue_overflow_drops_like_stock():
    on(); S = servers(); p = http_provider(S, max_queue_size=64, max_export_batch_size=64); t = p.get_tracer("x")
    for i in range(20000):
        with t.start_as_current_span("r"): pass
    p.shutdown(); assert 0 < len(S.spans) <= 20000 and len({x.span_id for x in S.spans}) == len(S.spans)
@case
def after_shutdown_is_quiet():
    on(); S = servers(); p = http_provider(S); t = p.get_tracer("x"); p.shutdown()
    with t.start_as_current_span("late") as s: s.set_attribute("a", 1)
    assert S.spans == []
@case
def default_queue_has_room():
    on(); S = servers(); q = lambda **k: (lambda sp: (getattr(sp, "_batch_processor", None) and (sp._batch_processor._max_queue_size, sp._batch_processor._max_export_batch_size)) or (sp.max_queue_size, sp.max_export_batch_size))(http_provider(S, **k)._active_span_processor._span_processors[0])
    assert q() == (16384, 512) and q(max_queue_size=4000) == (4000, 512), (q(), q(max_queue_size=4000))
    os.environ["OTEL_BSP_MAX_QUEUE_SIZE"] = "3000"; assert q()[0] in (3000, 2048), q()
@case
def tune_raises_limits():
    on(tune=True); S = servers(); p = http_provider(S); sp = p._active_span_processor._span_processors[0]; b = getattr(sp, "_batch_processor", None)
    assert (b._max_queue_size, b._max_export_batch_size) == (16384, 2048) if b else (sp.max_queue_size, sp.max_export_batch_size) == (16384, 2048)
    t = p.get_tracer("x")
    for i in range(5000):
        with t.start_as_current_span("r"): pass
    p.shutdown(); assert len(S.spans) == 5000
@case
def memory_is_stable():
    import gc; on(); from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider; from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter, SpanExportResult
    from turbo_otel import _encode
    class N(SpanExporter):
        def export(s, x): _encode.spans_bytes(x); return SpanExportResult.SUCCESS
        def shutdown(s): pass
    p = TracerProvider(shutdown_on_exit=False); p.add_span_processor(BatchSpanProcessor(N(), max_queue_size=50000)); t = p.get_tracer("x")
    rss = lambda: int(open("/proc/self/statm").read().split()[1]) * 4 // 1024
    def go(n):
        for i in range(n):
            try:
                with t.start_as_current_span("a", attributes={"k": f"v{i}"}) as s:
                    s.set_attribute("i", i); s.set_attribute("l", [1])
                    if i % 50 == 0: raise ValueError(i)
            except ValueError: pass
    go(30000); p.force_flush(); gc.collect(); a = rss(); go(120000); p.force_flush(); gc.collect(); b = rss(); assert b - a < 25, (a, b)
    cur = None
    for i in range(60000):                                       # endless parent chain must not keep ancestors alive
        s = t.start_span("c", context=trace.set_span_in_context(cur) if cur else None, attributes={"b": "x" * 500 + str(i)}); s.end(); cur = s
    p.force_flush(); gc.collect(); assert rss() - b < 45, (b, rss())

def spy(handler, tls=None):
    """HTTP(S) server whose handler(request, S) returns (status, headers); S.got records (path, headers, body)."""
    import threading, http.server
    class S: got = []; conns = 0
    class H(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def setup(s): S.conns += 1; super().setup()
        def do_POST(s):
            b = s.rfile.read(int(s.headers["content-length"])); S.got.append((s.path, {k.lower(): v for k, v in s.headers.items()}, b)); st, h = handler(s, S)
            if st is None: s.close_connection = True; return
            s.send_response(st); s.send_header("Content-Length", "0"); [s.send_header(*x) for x in h]; s.end_headers()
        def log_message(s, *a): pass
    h = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H); h.handle_error = lambda *a: None
    if tls: import ssl; c = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); c.load_cert_chain(tls); h.socket = c.wrap_socket(h.socket, server_side=True)
    threading.Thread(target=h.serve_forever, daemon=True).start(); S.port = h.server_port; S.url = f"http{'s' if tls else ''}://127.0.0.1:{h.server_port}/v1/"; return S
def shipped(S, n=3, spans=5, **kw):
    """Send n batches, return (exporter, direct sends)."""
    import turbo_otel; from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    ex = OTLPSpanExporter(endpoint=S.url + "traces", **kw); p = TracerProvider(shutdown_on_exit=False); p.add_span_processor(BatchSpanProcessor(ex)); t = p.get_tracer("x")
    for _ in range(n):
        for i in range(spans):
            with t.start_as_current_span("r"): pass
        p.force_flush()
    d = turbo_otel.status()["direct_sends"]; ex.keep = p; return ex, d
OK200 = lambda r, S: (200, [])
try: import requests as _rq
except ImportError: _rq = None                                 # SDK 1.45.0 sends through urllib3 itself: nothing to shortcut
D = lambda n: n if _rq else 0
@case
def direct_send_same_request_as_stock():
    S = spy(OK200); os.environ["OTEL_EXPORTER_OTLP_HEADERS"] = "x-tenant=a1,authorization=Bearer%20t"; import turbo_otel
    from opentelemetry.sdk.trace import TracerProvider
    m = on(); _, d = shipped(S); assert d == D(3), d; assert S.conns == 1; m.uninstall()
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    p = TracerProvider(shutdown_on_exit=False); p.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=S.url + "traces"))); 
    with p.get_tracer("x").start_as_current_span("r"): pass
    p.force_flush(); f = lambda g: (g[0], {k: v for k, v in g[1].items() if k != "content-length"}); assert f(S.got[0]) == f(S.got[-1]) and len(S.got) == 4, (f(S.got[0]), f(S.got[-1])); assert S.got[0][1]["x-tenant"] == "a1"
@case
def direct_send_gzip():
    import gzip; from opentelemetry.exporter.otlp.proto.http import Compression; on(); S = spy(OK200); _, d = shipped(S, compression=Compression.Gzip); assert d == D(3); assert S.got[0][1]["content-encoding"] == "gzip" and gzip.decompress(S.got[0][2])
@case
def direct_send_tls_verifies_certificates():
    import tempfile, logging; f = tempfile.mkdtemp() + "/c.pem"
    if subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", f, "-out", f + ".crt", "-days", "2", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"], capture_output=True).returncode: return
    open(f, "a").write(open(f + ".crt").read()); on(); S = spy(OK200, tls=f); _, d = shipped(S, certificate_file=f + ".crt"); assert d == D(3) and len(S.got) == 3
    S2 = spy(OK200, tls=f); os.environ["OTEL_EXPORTER_OTLP_TIMEOUT"] = "2"; _, d2 = shipped(S2, n=1, timeout=1); assert S2.got == [], "sent to a server with an untrusted certificate"
@case
def direct_send_steps_aside():
    if not _rq: return
    import requests; m = on(); P = spy(OK200); S = spy(OK200)                                       # proxy
    os.environ.update(http_proxy=f"http://127.0.0.1:{P.port}", no_proxy=""); _, d = shipped(S); assert d == 0 and len(P.got) == 3 and not S.got; del os.environ["http_proxy"]
    s = requests.Session(); s.auth = ("u", "p"); _, d = shipped(S, session=s); assert d == 0 and S.got[-1][1]["authorization"].startswith("Basic")          # auth
    class Mine(requests.Session): pass
    _, d = shipped(S, session=Mine()); assert d == 0
    C = spy(lambda r, S: (200, [("Set-Cookie", "lb=node1; Path=/")])); _, d = shipped(C, n=4); assert d == D(1) and C.got[-1][1].get("cookie") == "lb=node1", (d, C.got[-1][1])   # sticky load balancer
    def redirected():                                                                                # redirect: same outcome as stock, which stopped following in newer releases
        R = spy(lambda r, X: (307, [("Location", S.url + "moved")])); k = len(S.got); shipped2(R); return [g[0] for g in S.got[k:]], len(R.got)
    def shipped2(R):
        from opentelemetry.sdk.trace import TracerProvider; from opentelemetry.sdk.trace.export import BatchSpanProcessor
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        p = TracerProvider(shutdown_on_exit=False); p.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=R.url + "traces"))); s = p.get_tracer("x").start_span("r"); s.end(); p.force_flush()
    a = redirected(); m.uninstall(); b = redirected(); m.install(strict=True); assert a[0] == b[0], (a, b); assert b[0] or a[1] == b[1] == 1, (a, b)
    old = requests.adapters.HTTPAdapter.send; hits = []
    def mock(self, rq, **k): hits.append(1); return old(self, rq, **k)
    requests.adapters.HTTPAdapter.send = mock; shipped(S); assert len(hits) == 3, "a mocked adapter was bypassed"
@case
def direct_send_stale_connection():
    on(); S = spy(lambda r, S: (200, [("Connection", "close")]) ); _, d = shipped(S, n=4); assert d == D(4) and len(S.got) == 4
    F = spy(lambda r, S: (None, []) if len(S.got) == 2 else (200, [])); shipped(F, n=3); ok = len(F.got); assert ok >= 3, ok       # server drops the connection mid-request
@case
def direct_send_timeout():
    import time; on(); S = spy(lambda r, S: (time.sleep(3), (200, []))[1]); t = time.time(); shipped(S, n=1, timeout=1); assert time.time() - t < 2.9, time.time() - t
@case
def many_shapes_and_odd_names():
    on(); S = servers(); p = http_provider(S, max_queue_size=100000); t = p.get_tracer("x"); want = {}
    for i in range(12000):
        n = "a\"\n'%s{}" + chr(1488 + i % 27) + str(i % 700); a = {f"k{(i * j) % 900}\n\"'": [i, "v" * (i % 700), i * .5, i % 2 == 0, -i, i * 10**9][j % 6] for j in range(i % 9)}
        s = t.start_span(n, attributes=a); s.end(); want[s.get_span_context().span_id.to_bytes(8, "big")] = (n, a)
        if i % 400 == 0: p.force_flush()
    p.shutdown(); assert len(S.spans) == 12000, len(S.spans)
    for x in S.spans: assert (x.name, {q.key: getattr(q.value, q.value.WhichOneof("value")) for q in x.attributes}) == want[x.span_id]
@case
def two_export_threads_share_shapes():
    import threading; on(); sys.setswitchinterval(1e-6); S = [servers(), servers()]; P = [http_provider(x, max_queue_size=100000) for x in S]
    def f(q): 
        t = P[q].get_tracer("x")
        for i in range(8000):
            with t.start_as_current_span("r") as s: s.set_attribute("who", f"p{q}"); s.set_attribute("v", f"p{q}-{i}")
    T = [threading.Thread(target=f, args=(q,)) for q in (0, 1)]; [x.start() for x in T]; [x.join() for x in T]; [p.shutdown() for p in P]
    for q in (0, 1):
        g = [{a.key: a.value.string_value for a in x.attributes} for x in S[q].spans]; assert len(g) == 8000 and {d["v"] for d in g} == {f"p{q}-{i}" for i in range(8000)} and {d["who"] for d in g} == {f"p{q}"}

@case
def change_while_ending():
    """Upstream SDK behaviour: _on_ending may still change the span, and end metrics are honoured."""
    from opentelemetry.sdk.trace import TracerProvider, SpanProcessor; from opentelemetry.trace import SpanContext, TraceFlags
    L = SpanContext(1, 2, True, TraceFlags(1))
    class P(SpanProcessor):
        def _on_ending(self, span): span.set_attribute("late", 1); span.add_event("late"); hasattr(span, "add_link") and span.add_link(L); span.update_name("late"); out.append(span.is_recording())
        def on_end(self, span): out.append((span.name, dict(span.attributes), len(span.events), len(span.links)))
    def go():
        p = TracerProvider(shutdown_on_exit=False); p.add_span_processor(P()); t = p.get_tracer("x")
        with t.start_as_current_span("a"): t.start_span("b").end()
        return list(out)
    out = []; stock = go(); on(); out = []; turbo = go(); assert len(stock) >= 2 and stock == turbo, (stock, turbo)
@case
def parent_is_the_same_object():
    from opentelemetry.sdk.trace import TracerProvider; from opentelemetry import trace, context; import gc, weakref
    on(); t = TracerProvider(shutdown_on_exit=False).get_tracer("x")
    with t.start_as_current_span("a") as a:
        with t.start_as_current_span("b") as b: c = t.start_span("c")
    assert b.parent is a.get_span_context() and c.parent is b.get_span_context()
    r = trace.SpanContext(5, 6, True, trace.TraceFlags(1)); assert t.start_span("d", context=trace.set_span_in_context(trace.NonRecordingSpan(r))).parent is r
    w = weakref.ref(b); i = c.parent.span_id; del b; gc.collect(); assert w() is None and c.parent.span_id == i       # a child does not keep its parent alive
@case
def refuses_when_others_patched_first_and_reports_later_patches():
    import turbo_otel; from opentelemetry.sdk import trace as T; import functools
    o = T.Span.end
    @functools.wraps(o)
    def end(self, *a, **k): return o(self, *a, **k)
    T.Span.end = end; assert not turbo_otel.install() and "Span.end" in turbo_otel.status()["reason"], turbo_otel.status()
    T.Span.end = o; assert turbo_otel.install() and turbo_otel.status()["bypassed"] == [], turbo_otel.status()
    T.Span.end = end; assert turbo_otel.status()["bypassed"] == ["Span.end"]

if len(sys.argv) > 1:
    import logging; logging.getLogger().addHandler(logging.NullHandler())
    if "refuses" not in sys.argv[1]: logging.disable(50)
    {f.__name__: f for f in CASES}[sys.argv[1]](); sys.stdout.flush(); os._exit(0)
fails = []; n = 0
for v in list(os.environ):                                    # the host must not decide what these tests see
    if v.lower() in ("http_proxy", "https_proxy", "all_proxy", "no_proxy", "requests_ca_bundle", "curl_ca_bundle"): del os.environ[v]
for f in CASES:
    n += 1
    try: o = subprocess.run([sys.executable, "-X", "faulthandler", __file__, f.__name__], env={**os.environ, **E0}, capture_output=True, text=True, timeout=120); rc, err = o.returncode, o.stderr
    except subprocess.TimeoutExpired: rc, err = -99, "timeout"
    if rc: fails.append(f.__name__); print("FAIL", f.__name__, rc, " / ".join(err.strip().splitlines()[-3:])[-420:])
print("FAIL" if fails else "OK", f"| {n - len(fails)}/{n} edge cases"); sys.exit(bool(fails))
