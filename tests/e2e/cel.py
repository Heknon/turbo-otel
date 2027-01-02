import os
if os.environ.get("TURBO"): import turbo_otel; assert turbo_otel.install(), turbo_otel.status()
from celery import Celery, chain, group; from opentelemetry import trace
app = Celery("cel", broker="redis://127.0.0.1:6390/0", backend="redis://127.0.0.1:6390/1"); app.conf.update(broker_connection_retry_on_startup=True, task_always_eager=False)
t = trace.get_tracer("cel")
@app.task(bind=True, max_retries=2, default_retry_delay=0)
def step(self, n):
    with t.start_as_current_span("etl", attributes={"n": n}):
        for i in range(20):
            with t.start_as_current_span("row", attributes={"i": i}): pass
    if n % 10 == 7 and self.request.retries < 1: raise self.retry(countdown=0)
    if n % 10 == 9: raise ValueError(n)
    return n
@app.task
def add(x, k): return x + k
if __name__ == "__main__":
    rs = [step.delay(i) for i in range(60)] + [chain(step.s(i * 10), add.s(1), add.s(2)).delay() for i in range(20)] + [group(add.s(i, i) for i in range(5)).delay() for _ in range(5)]
    [r.get(timeout=60, propagate=False) for r in rs]
