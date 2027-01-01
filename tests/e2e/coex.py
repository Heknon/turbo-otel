"""Next to pyroscope, py-spy, sys.setprofile and ddtrace. Needs: uv pip install -p .work/venv/bin/python pyroscope-io pyroscope-otel py-spy ddtrace
ddfirst is expected to differ: ddtrace replaces OpenTelemetry's context, stock trees are wrong too, and turbo stays off."""
import run, subprocess as sp, os, time, collections
H=run.H; B=run.B
W='''
import os,sys,time,threading
M=os.environ["M"]
if "ddfirst" in M: import ddtrace; ddtrace.patch_all(); from ddtrace.profiling import Profiler
if os.environ.get("TURBO"): import turbo_otel; assert turbo_otel.install(), turbo_otel.status()
if "ddlast" in M: import ddtrace; ddtrace.patch_all()
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider; from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter as E
p=TracerProvider()
if "pyro" in M:
    import pyroscope; from pyroscope.otel import PyroscopeSpanProcessor
    pyroscope.configure(application_name="qa",server_address="http://127.0.0.1:9",sample_rate=100); p.add_span_processor(PyroscopeSpanProcessor())
p.add_span_processor(BatchSpanProcessor(E())); trace.set_tracer_provider(p); t=trace.get_tracer("c")
def w(k):
    for i in range(1500):
        with t.start_as_current_span("o",attributes={"k":k,"i":i}):
            with t.start_as_current_span("i") as s: sum(range(300)); s.set_attribute("z","q")
        if i%50==0: time.sleep(.02)
if "trace" in M: sys.setprofile(lambda *a:None); threading.setprofile(lambda *a:None)
T=[threading.Thread(target=w,args=(k,)) for k in range(4)]; [x.start() for x in T]; [x.join() for x in T]
p.shutdown(); print(turbo_otel.status() if os.environ.get("TURBO") else "")
'''
for M in __import__("sys").argv[1:] or ("plain","pyro","pyspy","trace","ddfirst","ddlast"):
    R={}
    for m in ("stock","turbo"):
        if os.path.exists(run.O): os.remove(run.O)
        c=sp.Popen([run.COL,"--config",H+"/collector.yaml"],stdout=sp.DEVNULL,stderr=sp.DEVNULL); run.wait("http://127.0.0.1:4318/")
        cmd=[B+"python","-c",W]
        if M=="pyspy": cmd=[B+"py-spy","record","-r","500","-o",run.W+"/fl.svg","--"]+cmd
        r=sp.run(cmd,env={**run.base,"M":M,"DD_TRACE_ENABLED":"true","DD_TRACE_AGENT_URL":"http://127.0.0.1:9","OTEL_BSP_MAX_QUEUE_SIZE":"100000",**({"TURBO":"1"} if m=="turbo" else {})},capture_output=True,text=True,timeout=120)
        time.sleep(.6); c.terminate(); c.wait(); S,_=run.read(); o=r
        par={s["spanId"]:s.get("parentSpanId") for s in S}; nm={s["spanId"]:s["name"] for s in S}; R[m]=(r.returncode,len(S),(collections.Counter((s["name"],nm.get(s.get("parentSpanId"))) for s in S),0))
    print("SAME" if R["stock"]==R["turbo"] else "DIFF",M,[(k,v[:2],dict(v[2][0])) for k,v in R.items()],o.stdout.strip()[-260:], "" if not o.returncode else o.stderr[-400:],flush=True)
