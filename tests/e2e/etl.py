import os, sys, asyncio, threading, multiprocessing as mp, logging
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
if os.environ.get("TURBO"): import turbo_otel; assert turbo_otel.install(), turbo_otel.status()
from opentelemetry import trace, context, propagate
from opentelemetry.sdk.trace import TracerProvider; from opentelemetry.sdk.trace.export import BatchSpanProcessor
if os.environ.get("PROTO") == "grpc": from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter; ex = lambda: OTLPSpanExporter(endpoint="http://127.0.0.1:4317", insecure=True)
else: from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter; ex = OTLPSpanExporter
def setup():
    p = TracerProvider(); p.add_span_processor(BatchSpanProcessor(ex())); trace.set_tracer_provider(p); return p
t = trace.get_tracer("etl")                                  # proxy: made before the provider, as modules do
def child(n, h):
    if trace.get_tracer_provider().__class__ is not TracerProvider: setup()
    c = propagate.extract(h)
    with t.start_as_current_span("job", context=c, attributes={"n": n}):
        for i in range(30):
            with t.start_as_current_span("row", kind=trace.SpanKind.CLIENT) as s: s.set_attributes({"i": i, "k": f"v{i}", "x": i * 1.5})
    trace.get_tracer_provider().force_flush(); return n
def rows(n):
    for i in range(n):
        with t.start_as_current_span("gen", attributes={"i": i}): yield i
async def aio():
    async def one(i):
        with t.start_as_current_span("co", attributes={"i": i}):
            await asyncio.sleep(0); await asyncio.to_thread(lambda: t.start_span("thr").end())
            if i % 50 == 3: raise asyncio.CancelledError
            with t.start_as_current_span("leaf"): await asyncio.sleep(0)
    with t.start_as_current_span("aio"): await asyncio.gather(*(one(i) for i in range(1000)), return_exceptions=True)
    try:
        with t.start_as_current_span("tg"):
            async with asyncio.TaskGroup() as g:
                async def bad(): raise KeyError("z")
                async def forever():
                    with t.start_as_current_span("forever"): await asyncio.sleep(99)
                g.create_task(forever()); await asyncio.sleep(0.01); g.create_task(bad())
    except* KeyError: pass
def main():
    mode = sys.argv[1]; p = setup()
    if mode in ("fork", "spawn", "forkserver"):
        with t.start_as_current_span("root"):
            h = {}; propagate.inject(h)
            with ProcessPoolExecutor(3, mp_context=mp.get_context(mode)) as e: list(e.map(child, range(40), [h] * 40))
    elif mode == "threads":
        def w(n):
            with t.start_as_current_span("w", attributes={"n": n}):
                for i in range(200):
                    with t.start_as_current_span("r", attributes={"i": i}): pass
        with ThreadPoolExecutor(16) as e: list(e.map(w, range(100)))
        T = [threading.Thread(target=w, args=(i,)) for i in range(20)]; [x.start() for x in T]; [x.join() for x in T]
    elif mode == "aio": asyncio.run(aio())
    elif mode == "gen":
        with t.start_as_current_span("root"): print(sum(rows(500)))
        g = rows(5); next(g); g.close(); next(rows(3))
    elif mode == "exit":
        with t.start_as_current_span("root"):
            for i in range(100): t.start_span("r").end()
        sys.exit(3)
    elif mode == "crash":
        with t.start_as_current_span("root"):
            for i in range(100): t.start_span("r").end()
            raise RuntimeError("crash")
    elif mode == "big":
        for n in range(20):
            with t.start_as_current_span("big", attributes={"sql": "x" * 200_000, "ids": list(range(5000)), "u": "\U0001f600" * 5000, "n": n, "neg": -2**63, "max": 2**63 - 1}): pass
            p.force_flush()
    elif mode == "deep":
        def f(n):
            with t.start_as_current_span("d", attributes={"n": n}): n and f(n - 1)
        f(300)
        with t.start_as_current_span("long"):
            for i in range(30000):
                with t.start_as_current_span("it", attributes={"i": i}): pass
                if i % 1000 == 0: p.force_flush()
if __name__ == "__main__": main()
