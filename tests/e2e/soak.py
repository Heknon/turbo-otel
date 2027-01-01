"""Long run: memory, threads, file descriptors and parent ids. usage: soak.py SECONDS, with a collector on :4318 and TURBO=1 for turbo."""
import os,sys,time,threading,random,gc,asyncio,psutil,logging
if os.environ.get("TURBO"): import turbo_otel; assert turbo_otel.install()
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider; from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter as E
from opentelemetry.trace import Link
D=float(sys.argv[1]); p=TracerProvider(); p.add_span_processor(BatchSpanProcessor(E())); t=p.get_tracer("s"); me=psutil.Process(); end=time.time()+D; N=[0]*6; bad=[]
def w(k):
    r=random.Random(k)
    while time.time()<end:
        try:
            with t.start_as_current_span(f"op{r.randrange(40)}",attributes={"k":k,f"dyn{r.randrange(400)}":"v"*r.randrange(50)}) as a:
                for j in range(r.randrange(12)):
                    with t.start_as_current_span("row",attributes={"j":j,"f":j*.5}) as s:
                        N[k]+=1
                        if trace.get_current_span() is not s or s.parent.span_id!=a.get_span_context().span_id: bad.append(1)
                        if r.random()<.02: s.add_event("e",{"x":1}); s.add_link(a.get_span_context())
                        if r.random()<.02: raise ValueError("v")
        except ValueError: pass
        N[k]+=1
        if r.random()<.3: time.sleep(.001)
async def co(k):
    r=random.Random(k)
    async def one():
        with t.start_as_current_span("a") as a:
            await asyncio.sleep(r.random()*.004)
            with t.start_as_current_span("b") as b:
                await asyncio.sleep(0)
                if b.parent.span_id!=a.get_span_context().span_id: bad.append(2)
        N[k]+=2
    while time.time()<end:
        T=[asyncio.create_task(one()) for _ in range(200)]
        for x in r.sample(T,20): x.cancel()
        await asyncio.gather(*T,return_exceptions=True)
T=[threading.Thread(target=w,args=(k,)) for k in range(4)]+[threading.Thread(target=lambda:asyncio.run(co(5)))]; [x.start() for x in T]
c0=time.process_time()
while time.time()<end: time.sleep(D/8); print(f"rss {me.memory_info().rss>>20}MB fds {me.num_fds()} thr {me.num_threads()} gc {len(gc.get_objects())} spans {sum(N)}",flush=True)
[x.join() for x in T]; p.force_flush(); p.shutdown(); print("TOTAL",sum(N),"bad",len(bad),"cpu us/span",round((time.process_time()-c0)/sum(N)*1e6,1), turbo_otel.status() if os.environ.get("TURBO") else "")
