"""Collector misbehaviour: span accounting. Every generated span has a unique seq; report delivered/dup."""
import run, subprocess as sp, os, sys, time, json, collections
H=run.H; B=run.B; bad=0
W='''
import os,sys,time,threading,logging,collections
class Cnt(logging.Handler):
    c=collections.Counter()
    def emit(s,r): s.c[r.getMessage()[:70]]+=1
logging.getLogger().addHandler(Cnt())
if os.environ.get("TURBO"): import turbo_otel; assert turbo_otel.install()
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider; from opentelemetry.sdk.trace.export import BatchSpanProcessor
if os.environ.get("PROTO")=="grpc": from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter as E; e=E(endpoint="http://127.0.0.1:4317",insecure=True)
else: from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter as E; e=E()
p=TracerProvider(); p.add_span_processor(BatchSpanProcessor(e,max_queue_size=60000)); t=p.get_tracer("c")
def w(k):
    for i in range(3000):
        with t.start_as_current_span("o",attributes={"seq":k*100000+i}):
            with t.start_as_current_span("i"): pass
        time.sleep(.002)
T=[threading.Thread(target=w,args=(k,)) for k in range(4)]; [x.start() for x in T]; [x.join() for x in T]
p.force_flush(60000); p.shutdown(); print(dict(Cnt.c.most_common(4)), turbo_otel.status()["encoders"] if os.environ.get("TURBO") else "")
'''
base=open(H+"/collector.yaml").read().replace("flush_interval: 200ms","append: true, flush_interval: 200ms")
def start(cfg): 
    open(run.W+"/c2.yaml","w").write(cfg); c=sp.Popen([run.COL,"--config",run.W+"/c2.yaml"],stdout=sp.DEVNULL,stderr=sp.DEVNULL); run.wait("http://127.0.0.1:4318/"); return c
def scen(name,cfg,act,extra={}):
    global bad
    for m in ("stock","turbo"):
        if os.path.exists(run.O): os.remove(run.O)
        c=start(cfg); q=sp.Popen([B+"python","-c",W],env={**run.base,**extra,**({"TURBO":"1"} if m=="turbo" else {})},stdout=sp.PIPE,stderr=sp.STDOUT,text=True)
        c=act(c) or c; o=q.communicate(timeout=150)[0]; time.sleep(.7); c.terminate(); c.wait(); S,_=run.read(); ids=collections.Counter(s["spanId"] for s in S)
        print(f"{name:34}{m:6} delivered {len(ids)}/24000 dup {sum(ids.values())-len(ids)} | {o.strip()[-330:]}",flush=True)
        if m=="turbo" and (len(ids)!=24000 or sum(ids.values())!=len(ids) and "frozen" not in name): bad+=1; print("   ^ LOST OR DUPLICATED SPANS")
def restart(c): time.sleep(2); c.terminate(); c.wait(); time.sleep(2.5); return start(base)
def kill(c): time.sleep(2); c.kill(); c.wait(); time.sleep(2); return start(base)
def freeze(c): time.sleep(2); c.send_signal(19); time.sleep(3); c.send_signal(18)
G={"PROTO":"grpc"}
for g,x in (("http",{}),("grpc",G)):
    scen("restart "+g,base,restart,x); scen("kill -9 "+g,base,kill,x); scen("frozen 3s "+g,base,freeze,x)
print("FAIL" if bad else "OK","|",bad,"outage scenarios lost spans"); sys.exit(bool(bad))
