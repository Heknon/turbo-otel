"""Send OTLP/HTTP requests through the exporter's own urllib3 pool, without requests re-deriving the same settings each time.

requests spends ~0.3 ms of CPU per call on proxies, netrc, cookies, header merging and URL parsing; the network part is ~0.03 ms.
The settings are derived once by requests itself and reused for up to 60 s. Anything out of the ordinary uses requests as before:
proxies, session auth, cookies, hooks, custom sessions or adapters, retry policies, mocked or patched requests, and redirects.
"""
import logging, time, weakref
_log = logging.getLogger("turbo_otel")
TTL = 60.0
try:
    import requests
    from requests import adapters as _ad, exceptions as _ex, sessions as _se
    from requests.structures import CaseInsensitiveDict
    from requests.utils import get_encoding_from_headers, select_proxy
    from urllib3 import exceptions as _u3
    from urllib3.util import Timeout
    _ORIG = (_se.Session.request, _se.Session.post, _se.Session.send, _ad.HTTPAdapter.send)
except Exception: requests = None                              # grpc-only installs
_KW = frozenset(("headers", "timeout", "verify", "cert", "data", "allow_redirects"))
_live = weakref.WeakSet()

def _untouched():
    S = _se.Session; s = S.send
    return S.request is _ORIG[0] and S.post is _ORIG[1] and _ad.HTTPAdapter.send is _ORIG[3] \
        and (s is _ORIG[2] or getattr(s, "opentelemetry_instrumentation_requests_applied", False))   # suppressed for exporters anyway

class Direct:
    def __init__(self, session):
        self.s = weakref.proxy(session); self.sig = None; self.until = 0.0; self.route = None; self.sent = 0
    def _derive(self, url, kw):
        s = self.s; headers = kw.get("headers")
        if s.auth is not None or len(s.cookies) or s.params or any(s.hooks.values()): return None
        ad = s.get_adapter(url)
        if type(ad) is not _ad.HTTPAdapter or getattr(ad.max_retries, "total", 1) != 0: return None
        prep = s.prepare_request(requests.Request("POST", url, data=b"x", headers=headers))
        env = s.merge_environment_settings(prep.url, {}, None, kw.get("verify"), kw.get("cert"))
        if select_proxy(prep.url, env["proxies"]): return None
        if hasattr(ad, "get_connection_with_tls_context"): conn = ad.get_connection_with_tls_context(prep, env["verify"], proxies=env["proxies"], cert=env["cert"])
        else: conn = ad.get_connection(prep.url, env["proxies"])
        ad.cert_verify(conn, prep.url, env["verify"], env["cert"])
        h = {k: v for k, v in prep.headers.items() if k.lower() != "content-length"}
        return conn, ad.request_url(prep, env["proxies"]), h, ad.max_retries, prep.url
    def send(self, orig, url, kw):
        """A requests.Response, or None when requests itself must do it."""
        data = kw.get("data"); hd = kw.get("headers")
        if type(data) is not bytes or not _KW.issuperset(kw) or not _untouched(): return None
        s = self.s; now = time.monotonic()
        sig = (url, tuple(s.headers.items()), tuple(hd.items()) if hd else None, kw.get("verify"), kw.get("cert"), s.verify, s.cert, s.trust_env)
        if now >= self.until or sig != self.sig: self.route = self._derive(url, kw); self.sig = sig; self.until = now + TTL
        if self.route is None or len(s.cookies) or s.auth is not None: return None
        conn, path, h, retries, full = self.route; t = kw.get("timeout")
        t = Timeout(connect=t[0], read=t[1]) if type(t) is tuple else t if isinstance(t, Timeout) else Timeout(connect=t, read=t)
        try:
            r = conn.urlopen("POST", path, body=data, headers=h, redirect=False, assert_same_host=False, preload_content=True, retries=retries, timeout=t)
        except _u3.MaxRetryError as e:                           # same mapping as requests.adapters.HTTPAdapter.send
            w = e.reason
            if isinstance(w, _u3.ConnectTimeoutError) and not isinstance(w, _u3.NewConnectionError): raise _ex.ConnectTimeout(e)
            if isinstance(w, _u3.ResponseError): raise _ex.RetryError(e)
            if isinstance(w, _u3.ProxyError): raise _ex.ProxyError(e)
            if isinstance(w, _u3.SSLError): raise _ex.SSLError(e)
            raise _ex.ConnectionError(e)
        except _u3.ReadTimeoutError as e: raise _ex.ReadTimeout(e)
        except _u3.SSLError as e: raise _ex.SSLError(e)
        except _u3.ClosedPoolError as e: self.until = 0.0; raise _ex.ConnectionError(e)
        except (_u3.ProtocolError, _u3.HTTPError, OSError) as e: raise _ex.ConnectionError(e)
        if 300 <= r.status < 400 and kw.get("allow_redirects", True): return None      # requests knows how to follow redirects
        if "set-cookie" in r.headers: self.route = None; self.until = float("inf"); self.sig = sig    # sticky sessions: requests from now on
        o = requests.Response(); o.status_code = r.status; o.reason = r.reason; o.headers = CaseInsensitiveDict(r.headers); o._content = r.data
        o._content_consumed = True; o.url = full; o.raw = r; o.encoding = get_encoding_from_headers(o.headers); self.sent += 1
        return o

def _session_of(exporter):
    s = getattr(exporter, "_session", None)
    if s is None: s = getattr(getattr(getattr(exporter, "_client", None), "_transport", None), "_session", None)      # SDK >= 1.45
    return s
def adopt(processor):
    """Give the OTLP/HTTP exporter behind this processor the direct path. Only plain requests.Session objects."""
    if requests is None: return
    ex = getattr(processor, "span_exporter", None) or getattr(getattr(processor, "_batch_processor", None), "_exporter", None) or getattr(processor, "_exporter", None)
    if ex is None or not any(c.__module__.startswith("opentelemetry.exporter.otlp.proto.http.") for c in type(ex).__mro__): return
    s = _session_of(ex)
    if type(s) is not requests.Session or "post" in s.__dict__ or "request" in s.__dict__: return
    d = Direct(s); w = weakref.ref(s)
    def post(url, data=None, json=None, **kw):
        if json is None:
            r = d.send(None, url, {"data": data, **kw})
            if r is not None: return r
        return _se.Session.post(w(), url, data=data, json=json, **kw)
    def request(method, url, **kw):
        if method == "POST":
            r = d.send(None, url, kw)
            if r is not None: return r
        return _se.Session.request(w(), method, url, **kw)
    s.post = post; s.request = request; s._turbo_direct = d; _live.add(s)
def release():
    for s in list(_live):
        for n in ("post", "request", "_turbo_direct"): s.__dict__.pop(n, None)
    _live.clear()
def state(): return sum(s._turbo_direct.sent for s in list(_live) if "_turbo_direct" in s.__dict__)
