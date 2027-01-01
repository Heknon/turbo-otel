# turbo-otel

[![CI](https://github.com/Heknon/turbo-otel/actions/workflows/ci.yml/badge.svg)](https://github.com/Heknon/turbo-otel/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/turbo-otel)](https://pypi.org/project/turbo-otel/)

Makes OpenTelemetry tracing in Python use about a tenth of the CPU. Pure Python, the same spans, no sampling. You add one call.

```bash
pip install turbo-otel
```
```python
import turbo_otel
turbo_otel.install()      # once per process, at startup. Never raises.
```

It patches the OpenTelemetry SDK while your program runs. You keep the normal OpenTelemetry API, exporters and collector. If anything looks unfamiliar, it
steps aside and you get stock OpenTelemetry.

| CPU per span | Stock | turbo-otel | A job that spends 15% of its CPU on OpenTelemetry |
|---|---|---|---|
| OTLP over HTTP | 119 us | 12 us | 1.8% |
| OTLP over gRPC | 120 us | 14 us | 2.1% |
| With a custom span processor | 130 us | 23 us | 3.0% |
| Log records | 68 us | 44 us | 10.2% |

SDK 1.46.2, Python 3.12, one span with a few attributes. Compare the ratios, not the microseconds: `python tests/bench.py` measures your machine.

**Needs** Linux, CPython 3.8 to 3.14, and the OTLP exporter. macOS and Windows are untested. Not affiliated with the OpenTelemetry project.

## When it stays off
It uses stock OpenTelemetry and logs one warning if: the SDK is not on the tested list and fails the startup check below, SDK and exporter versions differ, Python is not
CPython 3.8-3.14 with the GIL, other code already patched the tracer, `Span` or context (ddtrace loaded first, for example), or its own startup check fails.
The first items encoded in each process are also encoded by the stock encoder; any difference switches that signal to stock for good.

## Which OpenTelemetry versions
- **On the tested list** (every release from 1.18.0 to 1.46.2): on immediately.
- **Newer, up to one minor version ahead** (1.46.x, 1.47.x): `install()` first runs about 30 kinds of span on stock, then again on turbo, and turns on only if
  the results are identical. Takes about half a second, once per process, and logs one warning. `status()["verified"]` says `startup check`.
- **Anything else:** pip refuses it (`>=1.18,<1.48`), and at runtime it stays on stock.

The startup check cannot prove as much as the full test matrix. Set `TURBO_OTEL_ONLY_TESTED=1` to allow listed versions only.

## Settings
| Variable | Effect |
|---|---|
| `TURBO_OTEL=off` | Kill switch. Needs a process restart, not a deploy. |
| `TURBO_OTEL_SEND=off` | Send through `requests` as usual. By default plain sessions go straight to the exporter's own urllib3 pool. |
| `TURBO_OTEL_TUNE=1` | At least 2048 spans per request. Leave off if your collector limits request size (gRPC default: 4 MiB). |
| `TURBO_OTEL_ONLY_TESTED=1` | Stay on stock for any SDK version that is not on the tested list. |
| `TURBO_OTEL_ALLOW_UNTESTED=1` | Skip the version rules and the startup check. For CI. |

**Queue size.** Stock keeps 2048 finished spans and silently drops the rest in a burst. Processors created after `install()` get 16384 (about 10 MB if
full) unless you pass a size or set `OTEL_BSP_MAX_QUEUE_SIZE`. Under `opentelemetry-instrument` the processor already exists when your code runs, so set
`OTEL_BSP_MAX_QUEUE_SIZE=16384` yourself.

`turbo_otel.status()` returns `active`, `reason`, `direct_sends` and encoder state: export it as a metric. `turbo_otel.uninstall()` restores stock at runtime.

## Runbook
1. **Tracing looks wrong:** set `TURBO_OTEL=off`, restart, compare. If it is still wrong, it is not this package.
2. **No CPU gain:** check `status()`. `active: False` gives the reason; `encoders: stock` means the self-check found a difference: report the log line.
3. **SDK upgrade:** the package requires `opentelemetry-sdk` and `opentelemetry-api` `>=1.18,<1.48`. A release inside that range works
   at once if it passes the startup check. To put it on the tested list and move the limit up, see CONTRIBUTING.md.
4. **Measuring the gain:** compare total process CPU for the same job with `TURBO_OTEL=off` and on.

## Differences from stock you may notice
- One span that OTLP cannot encode (for example a name with a broken surrogate) is dropped alone and logged. Stock loses its whole batch.
- Exception stack traces no longer include OpenTelemetry's own frames.
- `on_end` receives the span object itself, not a copy. It is read-only by then.
- Code that replaces `Span.end`, `Span.set_attribute` or `BatchSpanProcessor.on_end` **after** `install()` is not called for turbo spans. `status()["bypassed"]` lists it.

## Shutdown (stock has this too)
Spans still queued when a process is killed are lost. `uvicorn --workers N` exits without running `atexit`: call `provider.shutdown()` in your lifespan
handler. Same for any process that dies on an unhandled SIGTERM.

## Not accelerated (works, stock speed)
Spans with links or a custom sampler, attribute length limits, spans that carry events, exceptions or an explicit status (encoding only), and creating
log records (only their encoding is faster). Metrics are untouched. SDK releases before 1.18 always run stock.

## How it gets cheap
- Span objects build context, events, links and locks only when something reads them.
- Each set of attribute names gets its own generated encoder after 24 sightings (at most 256; other spans use the general one).
- `requests` spends ~0.3 ms of CPU per call re-deriving proxies, cookies and headers. Its answers are reused for up to 60 s. Proxies, session auth,
  cookies, custom sessions or adapters, mocks and redirects all go through `requests` unchanged. Applies to exporters added after `install()`.

## How it is tested
Every check compares turbo with stock: random programs, hostile input, real HTTP and gRPC servers, and FastAPI, Flask, gunicorn, Celery, gevent and
multiprocessing sending to a real OpenTelemetry Collector, including collector crashes. Every SDK release since 1.18.0 is tested every night. See
[CONTRIBUTING.md](https://github.com/Heknon/turbo-otel/blob/master/CONTRIBUTING.md).

## Python 3.8
Tested with every SDK from 1.18.0 to 1.33.1, the last one OpenTelemetry released for 3.8.
