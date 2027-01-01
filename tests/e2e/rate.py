import os,sys,time,threading,logging
logging.disable(50)
if os.environ.get("TURBO"): import turbo_otel; assert turbo_otel.install()
from opentelemetry.sdk.trace import TracerProvider; from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter as E
p=TracerProvider(); p.add_span_processor(BatchSpanProcessor(E())); t=p.get_tracer("s"); R=float(sys.argv[1]); D=8; n=[0]*4
def w(k):                                       # ETL-like: bursts of 200 rows, paced to the target rate
    s0=time.perf_counter(); i=0
    while (e:=time.perf_counter()-s0)<D:
        if i>e*R/4: time.sleep(.002); continue
        with t.start_as_current_span("batch"):
            for j in range(200):
                with t.start_as_current_span("row",attributes={"j":j,"t":"x"}): pass
        i+=201
    n[k]=i
c0=time.process_time(); T=[threading.Thread(target=w,args=(k,)) for k in range(4)]; [x.start() for x in T]; [x.join() for x in T]; p.shutdown(); print(sum(n), round((time.process_time()-c0)/D*100))
