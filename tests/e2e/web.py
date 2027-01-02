import os, asyncio, logging, sqlite3
if os.environ.get("TURBO"): import turbo_otel; assert turbo_otel.install(), turbo_otel.status()
from fastapi import FastAPI, BackgroundTasks, HTTPException, WebSocket
from fastapi.responses import StreamingResponse
import httpx
from opentelemetry import trace
t = trace.get_tracer("web"); app = FastAPI(); log = logging.getLogger("web")
def bg(n):
    with t.start_as_current_span("bg", attributes={"n": n}): pass
@app.get("/item/{n}")
async def item(n: int, b: BackgroundTasks):
    with t.start_as_current_span("work") as s:
        s.set_attribute("n", n); s.add_event("e", {"n": n}); log.warning("item %d", n)
        async def part(i):
            with t.start_as_current_span("part", attributes={"i": i, "tags": ["a", str(i)]}): await asyncio.sleep(0.001 * (i % 3))
        await asyncio.gather(*(part(i) for i in range(5)))
        try:
            async with asyncio.timeout(0.002):
                with t.start_as_current_span("slow"): await asyncio.sleep(5)
        except TimeoutError: pass
    b.add_task(bg, n); return {"n": n}
@app.get("/sync/{n}")
def sync(n: int):
    c = sqlite3.connect(":memory:"); c.execute("create table x(a)")
    with t.start_as_current_span("db"): c.cursor().execute("insert into x values (?)", (n,))
    return n
@app.get("/fan/{n}")
async def fan(n: int):
    port = os.environ["PORT"]
    async with httpx.AsyncClient() as c: await asyncio.gather(*(c.get(f"http://127.0.0.1:{port}/sync/{n}") for _ in range(3)))
    return n
@app.get("/stream/{n}")
async def stream(n: int):
    async def g():
        for i in range(4):
            with t.start_as_current_span("chunk", attributes={"i": i}): yield b"x" * 10
    return StreamingResponse(g())
@app.get("/boom/{n}")
async def boom(n: int):
    with t.start_as_current_span("bad"): raise ValueError("boom") if n % 2 else HTTPException(418)
