"""Cheaper OpenTelemetry tracing for CPython, by monkey patching the SDK. See README.md.

    import turbo_otel
    turbo_otel.install()        # never raises; falls back to stock OpenTelemetry when unsure
"""
from __future__ import annotations
import logging, os, sys, sysconfig, threading
from importlib import metadata
from typing import Optional

__version__ = "1.0.0"
__all__ = ["install", "uninstall", "status", "__version__"]
_log = logging.getLogger("turbo_otel")
_lock = threading.RLock()
_saved: list = []                       # (owner, attribute, original), newest last
_state = {"active": False, "reason": "install() not called", "sdk": None, "tune": False, "verified": None}
_OFF = ("0", "off", "false", "no")


def _on(name):
    return os.environ.get(name, "").strip().lower() in ("1", "true", "yes", "on")


def _dist(name):
    try: return metadata.version(name)
    except metadata.PackageNotFoundError: return None


def _minor(v):
    return tuple(int("".join(c for c in x if c.isdigit()) or 0) for x in v.split(".")[:2])


def _refuse():
    """Why this environment must run stock OpenTelemetry, or None."""
    from ._tested import TESTED
    if os.environ.get("TURBO_OTEL", "").strip().lower() in _OFF: return "disabled by TURBO_OTEL"
    if sys.implementation.name != "cpython": return "needs CPython"
    if not (3, 8) <= sys.version_info[:2] <= (3, 14): return "untested Python %d.%d" % sys.version_info[:2]
    if sysconfig.get_config_var("Py_GIL_DISABLED"): return "free-threaded Python is not supported"
    if os.environ.get("OTEL_SDK_DISABLED", "").strip().lower() == "true": return "OTEL_SDK_DISABLED is set"
    sdk = _state["sdk"] = _dist("opentelemetry-sdk")
    if sdk is None: return "opentelemetry-sdk is not installed"
    force = _on("TURBO_OTEL_ALLOW_UNTESTED")
    top = max(map(_minor, TESTED))
    _state["verified"] = "tested release" if sdk in TESTED else "forced" if force else "startup check"
    if _state["verified"] == "startup check":
        if _on("TURBO_OTEL_ONLY_TESTED"): return f"opentelemetry-sdk {sdk} is not on the tested list"
        if not (1, 18) <= _minor(sdk) <= (top[0], top[1] + 1): return f"opentelemetry-sdk {sdk} is outside the supported range"
    common = _dist("opentelemetry-exporter-otlp-proto-common")
    if common is None: return "opentelemetry-exporter-otlp-proto-common is not installed"
    if common != sdk and not force: return f"opentelemetry-exporter-otlp-proto-common {common} does not match SDK {sdk}"
    return None


def _patch(owner, name, new):
    _saved.append((owner, name, owner.__dict__[name]))
    setattr(owner, name, new)


def _rollback():
    while _saved:
        owner, name, old = _saved.pop()
        setattr(owner, name, old)
    m = sys.modules.get("turbo_otel._send")
    if m is not None: m.release()


def install(tune: Optional[bool] = None, strict: bool = False) -> bool:
    """Patch OpenTelemetry. Returns True when active. Safe to call twice, and before or after the provider exists.

    BatchSpanProcessors created afterwards get a 16384-span queue (stock: 2048) unless a size is given or OTEL_BSP_MAX_QUEUE_SIZE is set.
    tune=True (or TURBO_OTEL_TUNE=1) also raises them to >=2048 spans per request. Leave it off if your collector limits request size (gRPC: 4 MiB).
    strict=True raises instead of falling back; meant for tests.
    """
    with _lock:
        if _state["active"]: return True
        if tune is None: tune = _on("TURBO_OTEL_TUNE")
        try: why = _refuse()
        except Exception as e: why = f"environment check failed: {e!r}"
        if why is None:
            try:
                from . import _core, _encode
                check = _state["verified"] == "startup check"
                if check:                       # not a release we tested: compare stock and turbo here, before any application span
                    from . import _check
                    before = _check.run()
                _core.apply(_patch, tune); _encode.apply(_patch, os.environ.get("TURBO_OTEL_SEND", "").strip().lower() not in _OFF); _core.self_check()
                if check:
                    diff = _check.compare(before, _check.run())
                    if diff: raise RuntimeError("startup check found a difference: " + diff)
                    _log.warning("turbo_otel: opentelemetry-sdk %s is not on the tested list; it passed the startup check", _state["sdk"])
                _state.update(active=True, reason="active", tune=bool(tune))
                _log.info("turbo_otel %s active (SDK %s)", __version__, _state["sdk"])
                return True
            except Exception as e:
                why = f"setup failed: {e!r}"
                _rollback()
        _state.update(active=False, reason=why)
        if strict: raise RuntimeError(f"turbo_otel: {why}")
        _log.warning("turbo_otel is off, using stock OpenTelemetry: %s", why)
        return False


def uninstall() -> None:
    """Restore stock OpenTelemetry. Spans already open finish and export normally."""
    with _lock:
        _rollback()
        if _state["active"]: _state.update(active=False, reason="uninstalled")


def status() -> dict:
    """For health checks: active, reason, sdk, tune, and per-signal encoder state."""
    s = dict(_state)
    if s["active"]:
        from . import _core, _encode
        s["encoders"] = _encode.states(); s["direct_sends"] = _encode._send.state()
        s["bypassed"] = _core.foreign()         # SDK functions someone patched after us; turbo spans do not go through them
    return s
