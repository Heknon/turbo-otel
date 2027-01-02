"""With TURBO_OTEL_ONLY_TESTED, an SDK that is not on the list: install() must decline and tracing must work untouched."""
import logging, os; logging.disable(50); os.environ.pop("TURBO_OTEL_ALLOW_UNTESTED", None)
os.environ["TURBO_OTEL_ONLY_TESTED"] = "1"; import turbo_otel; from opentelemetry.sdk import trace as st
from turbo_otel import _tested; from importlib.metadata import version
_tested.TESTED = _tested.TESTED - {version("opentelemetry-sdk")}
b = dict(st.Tracer.__dict__); assert turbo_otel.install() is False; assert dict(st.Tracer.__dict__) == b
seen = []
class P(st.SpanProcessor):
    def on_end(s, x): seen.append(x.name)
p = st.TracerProvider(); p.add_span_processor(P())
with p.get_tracer("x").start_as_current_span("a") as s: s.set_attribute("k", 1)
assert seen == ["a"]; print("OK | declined:", turbo_otel.status()["reason"])
