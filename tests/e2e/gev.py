from gevent import monkey; monkey.patch_all()
import gevent, os, etl; from gevent.pool import Pool
p = etl.setup(); t = etl.t
def w(n):
    with t.start_as_current_span("w", attributes={"n": n}):
        for i in range(20):
            with t.start_as_current_span("r", attributes={"i": i}): gevent.sleep(0)
Pool(200).map(w, range(300)); p.shutdown()
