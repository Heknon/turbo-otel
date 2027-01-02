import os, logging
if os.environ.get("TURBO"): import turbo_otel; assert turbo_otel.install(), turbo_otel.status()
from flask import Flask; from concurrent.futures import ThreadPoolExecutor; from opentelemetry import trace, context
t = trace.get_tracer("fl"); app = Flask(__name__)
@app.get("/a/<int:n>")
def a(n):
    @t.start_as_current_span("deco")
    def f(i):
        with t.start_as_current_span("in", attributes={"i": i, "f": i / 3, "b": i % 2 == 0, "s": "é" * i}): return i
    with ThreadPoolExecutor(4) as ex: return str(sum(ex.map(f, range(8))) + f(n))
@app.get("/x/<int:n>")
def x(n):
    logging.getLogger("fl").error("bad %d", n)
    with t.start_as_current_span("x"): raise RuntimeError("x")
