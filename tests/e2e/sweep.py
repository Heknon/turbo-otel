"""Highest span rate without loss, default settings."""
import run,subprocess as sp,os,time,re
def count():
    d=open(run.O,"rb"); c=0
    for l in d: c+=l.count(b'"spanId"')
    return c
for R in (2000,5000,10000,20000,30000,50000):
    o=[]
    for m in ("stock","turbo"):
        if os.path.exists(run.O): os.remove(run.O)
        c=sp.Popen([run.COL,"--config",run.H+"/collector.yaml"],stdout=sp.DEVNULL,stderr=sp.DEVNULL); run.wait("http://127.0.0.1:4318/")
        r=sp.run([run.B+"python","rate.py",str(R)],cwd=run.H,env={**run.base,**({"TURBO":"1"} if m=="turbo" else {})},capture_output=True,text=True); time.sleep(.6); c.terminate(); c.wait()
        made,cpu=map(int,r.stdout.split()); o.append(f"{m}: made {made} lost {100*(made-count())/made:.1f}% core {cpu}%")
    print(R,"/s |"," | ".join(o),flush=True)
