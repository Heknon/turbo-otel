# Changelog

## 1.0.0
First release.
- Cheaper spans, context handling, OTLP encoding and sending (HTTP and gRPC), in pure Python. Cheaper log encoding.
- OpenTelemetry SDK 1.18.0 to 1.46.2, tested on Python 3.8 to 3.14. Newer 1.46.x and 1.47.x releases turn on if a startup check against stock passes.
- Falls back to stock OpenTelemetry when anything is unknown or different. `TURBO_OTEL=off` turns it off.
- New batch processors hold 16384 waiting spans instead of 2048.
