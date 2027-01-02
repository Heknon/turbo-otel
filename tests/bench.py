"""CPU per span / log record, all threads, export included. usage: bench.py [reps] [--max-share-of-stock 0.35]   (the second form is the CI regression gate)"""
import json, os, statistics as st, subprocess, sys, time
def child(sig, engine, url):
    import logging, warnings; warnings.simplefilter("ignore")
    N = 20000; tune = engine.endswith("+tune")
    if engine != "none" and engine != "stock": import turbo_otel; turbo_otel.install(strict=True, tune=tune)
    X = "x" * 16; K = [f"etl.a{k}" for k in range(7)]
    if engine == "none":
        if sig == "logs":
            lg = logging.getLogger("a"); lg.setLevel(10); lg.propagate = False; lg.addHandler(logging.NullHandler())
            def go(n):
                for i in range(n): lg.info("row %d done", i, extra={"etl.row": i, "etl.table": X})
        else:
            def go(n):
                for i in range(n): pass
        flush = lambda: None
    elif sig == "logs":
        import importlib
        for m in ("opentelemetry.sdk.logs", "opentelemetry.sdk._logs"):
            try: L = importlib.import_module(m); break
            except ImportError: pass
        LX = importlib.import_module(L.__name__ + ".export"); H = getattr(L, "LoggingHandler", None)
        if H is None: from opentelemetry.instrumentation.logging.handler import LoggingHandler as H
        for m in ("log_exporter", "_log_exporter"):
            try: le = importlib.import_module("opentelemetry.exporter.otlp.proto.http." + m); break
            except ImportError: pass
        lp = L.LoggerProvider(shutdown_on_exit=False); lp.add_log_record_processor(LX.BatchLogRecordProcessor(le.OTLPLogExporter(endpoint=url + "/v1/logs"), max_queue_size=100000))
        lg = logging.getLogger("a"); lg.setLevel(10); lg.propagate = False; lg.addHandler(H(logger_provider=lp)); flush = lp.force_flush
        def go(n):
            for i in range(n): lg.info("row %d done", i, extra={"etl.row": i, "etl.table": X})
    else:
        from opentelemetry.sdk.trace import TracerProvider, SpanProcessor
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
        if sig == "grpc": from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter as E; ex = E(endpoint=url, insecure=True)
        else: from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter as E; ex = E(endpoint=url + "/v1/traces")
        p = TracerProvider(shutdown_on_exit=False)
        if sig == "hook":
            class Live(SpanProcessor):
                def on_start(self, span, parent_context=None): span.set_attribute("live", True)
            p.add_span_processor(Live())
        p.add_span_processor(BatchSpanProcessor(ex, max_queue_size=100000)); t = p.get_tracer("x"); flush = p.force_flush
        def go(n):
            with t.start_as_current_span("batch"):
                for i in range(n):
                    with t.start_as_current_span("row") as s:
                        for k in K: s.set_attribute(k, X)
                        s.set_attribute("etl.row", i); s.set_attribute("etl.key", f"key-{i}"); s.set_attribute("etl.score", i * .5)
    go(600); flush(); c = time.process_time(); go(N); flush(); print((time.process_time() - c) / N * 1e6); sys.stdout.flush(); os._exit(0)
def sink(kind):
    if kind == "grpc":
        import grpc; from concurrent import futures
        from opentelemetry.proto.collector.trace.v1 import trace_service_pb2 as pb
        ok = pb.ExportTraceServiceResponse()
        h = grpc.method_handlers_generic_handler("opentelemetry.proto.collector.trace.v1.TraceService", {"Export": grpc.unary_unary_rpc_method_handler(lambda r, c: b"", None, None)})
        s = grpc.server(futures.ThreadPoolExecutor(2), options=[("grpc.max_receive_message_length", 1 << 26)]); s.add_generic_rpc_handlers((h,)); print("127.0.0.1:%d" % s.add_insecure_port("127.0.0.1:0"), flush=True); s.start(); s.wait_for_termination()
    import http.server
    class H(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def do_POST(s): s.rfile.read(int(s.headers["content-length"])); s.send_response(200); s.send_header("Content-Length", "0"); s.end_headers()
        def log_message(s, *a): pass
    http.server.ThreadingHTTPServer.handle_error = lambda *a: None
    h = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H); print(f"http://127.0.0.1:{h.server_port}", flush=True); h.serve_forever()
if len(sys.argv) > 2 and sys.argv[1] == "child": child(*sys.argv[2:5])
if len(sys.argv) > 2 and sys.argv[1] == "sink": sink(sys.argv[2])
reps = int(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1].isdigit() else 5; gate = float(sys.argv[sys.argv.index("--max-share-of-stock") + 1]) if "--max-share-of-stock" in sys.argv else None
P = {k: subprocess.Popen([sys.executable, __file__, "sink", k], stdout=subprocess.PIPE, text=True) for k in ("http", "grpc")}; U = {k: p.stdout.readline().strip() for k, p in P.items()}
ENG = ["none", "stock", "turbo", "turbo+tune"]; out = {}; bad = 0
try:
    for sig in ("http", "grpc", "hook", "logs"):
        D = {e: [] for e in ENG}
        for _ in range(reps):
            for e in ENG:
                if e.endswith("+tune") and sig != "http": continue
                o = subprocess.run([sys.executable, __file__, "child", sig, e, U["grpc" if sig == "grpc" else "http"]], capture_output=True, text=True)
                if not o.stdout: sys.exit(f"{sig} {e}: {o.stderr[-800:]}")
                D[e].append(float(o.stdout))
        b = st.median(D["none"]); s = st.median(D["stock"]) - b
        for e in ENG[1:]:
            if D[e]:
                m = st.median(D[e]) - b; share = 15 * m / s / (85 + 15 * m / s) * 100; out[f"{sig}/{e}"] = m; print(f"{sig:5}{e:10}{m:6.1f} us  {m / s * 100:4.0f}% of stock | a 15% job -> {share:4.1f}%", flush=True)
                if gate and e == "turbo" and sig != "logs" and m / s > gate: bad = 1; print("  ^ REGRESSION")
finally: [p.kill() for p in P.values()]
sys.exit(bad)
