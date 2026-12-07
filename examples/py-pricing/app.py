"""py-pricing — the Python service of the cross-language goLogs example.

    java-gateway  --GET /api/order/{id}-->  go-inventory  --GET /price/{id}-->  py-pricing

The service shows the Python SDK integration points:

* ``golog.init(...)`` + ``golog.Handler`` on the root logger, so every
  ``logging`` call is shipped with ``trace_id``/``span_id`` from the request
  context;
* ``golog.contrib.flask.GologFlask``, which starts the SERVER span, continues the
  inbound ``traceparent``, makes the span current for the whole request (so the
  view's log records carry ``trace_id``/``span_id``) and writes ``X-Trace-Id``;
* ``logging.error(..., exc_info=True)`` on the failing path, which becomes the
  protocol ``error{type,message,stack}`` object;
* a signal-safe shutdown: the ``SIGTERM``/``SIGINT`` handlers only set a flag,
  the log line and the ``golog.shutdown()`` flush run on the normal path (a
  handler that logged or took the SDK lock could self-deadlock).

Endpoints:

    GET /price/<id>   price of an item (even ids are the 50ms slow path and log
                      a WARN because they are expensive)
    GET /price/boom   raises on purpose (ERROR + exception stack)
    GET /healthz      readiness probe (not traced)

Run it by hand:  python app.py     (see docs/examples.md)
"""

from __future__ import annotations

import logging
import os
import signal
import sys
import threading
import time

from flask import Flask, jsonify
from werkzeug.serving import make_server

import golog
from golog.contrib.flask import GologFlask

SERVICE = os.environ.get("GOLOG_SERVICE", "py-pricing")
LISTEN = os.environ.get("PRICING_ADDR", "127.0.0.1:8082")
SLOW_SECONDS = 0.05
EXPENSIVE_THRESHOLD = 100.0

log = logging.getLogger("py_pricing.app")


class PricingBoom(RuntimeError):
    """Raised by /price/boom: the deliberate failure of the example."""


def _configure_logging() -> None:
    """Install the goLogs handler next to a plain stdout handler."""
    root = logging.getLogger()
    root.setLevel(logging.INFO)

    # The console handler gets the SDK's TraceLogFilter too, so `%(trace_id)s`
    # works in the local format. Filters run per record, so both handlers agree.
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(
        logging.Formatter(
            "%(asctime)s %(levelname)-5s [%(trace_id)s] %(name)s - %(message)s"
        )
    )
    console.addFilter(golog.TraceLogFilter())
    root.addHandler(console)

    endpoint = os.environ.get("GOLOG_ENDPOINT", "")
    api_key = os.environ.get("GOLOG_API_KEY", "")
    if endpoint and api_key:
        golog.init(
            endpoint=endpoint,
            api_key=api_key,
            service=SERVICE,
            env=os.environ.get("GOLOG_ENV", "dev"),
            version="1.0.0",
            # INFO records carry the caller (`file.py:line`) too.
            capture_caller=True,
            flush_interval=0.5,
        )
        root.addHandler(golog.Handler(level=logging.INFO))
    else:
        print("py-pricing: GOLOG_ENDPOINT/GOLOG_API_KEY not set; logs go to stdout only",
              file=sys.stderr)


def _price_for(item_id: str) -> float:
    """Deterministic price: expensive (and slow) for even numeric ids."""
    try:
        number = int(item_id)
    except ValueError:
        return 9.99
    return 199.50 if number % 2 == 0 else 19.90


def _is_slow(item_id: str) -> bool:
    try:
        return int(item_id) % 2 == 0
    except ValueError:
        return False


def create_app() -> Flask:
    _configure_logging()

    app = Flask(__name__)
    # SERVER span + inbound traceparent extraction + X-Trace-Id response header.
    # The adapter also makes the span current for the whole request, so the log
    # records of the views carry trace_id/span_id.
    GologFlask(app)

    @app.get("/healthz")
    def healthz():
        return jsonify({"status": "ok", "service": SERVICE})

    @app.get("/price/<item_id>")
    def price(item_id: str):
        started = time.time()
        log.info("pricing requested", extra={"item_id": item_id, "currency": "USD"})
        slow = _is_slow(item_id)
        if slow:
            # The slow path: a real service would call a pricing provider here.
            time.sleep(SLOW_SECONDS)
        amount = _price_for(item_id)
        if amount >= EXPENSIVE_THRESHOLD:
            log.warning(
                "price above the threshold",
                extra={"item_id": item_id, "price": amount, "currency": "USD",
                       "slow_path": slow},
            )
        log.info(
            "pricing computed",
            extra={"item_id": item_id, "price": amount, "currency": "USD",
                   "slow_path": slow, "elapsed_ms": round((time.time() - started) * 1000, 3)},
        )
        return jsonify({"id": item_id, "price": amount, "currency": "USD", "slow": slow})

    @app.get("/price/boom")
    def boom():
        """Deliberate failure: logs the exception with its traceback, then raises.

        Flask turns the re-raised exception into a 500 (and logs it a second
        time through ``app.logger``), which the Go caller reports as an ERROR log
        of its own — both records carry the same trace id.
        """
        log.warning("starting the deliberate error path", extra={"item_id": "boom"})
        try:
            raise PricingBoom("pricing provider returned HTTP 503 (simulated outage)")
        except PricingBoom:
            log.error("pricing provider failed", exc_info=True, extra={"item_id": "boom"})
            raise

    return app


def main() -> None:
    host, _, port = LISTEN.rpartition(":")
    app = create_app()

    # The signal handler only records the signal and sets a flag. A handler runs
    # in the main thread and may interrupt it in the middle of a logging/SDK
    # call, i.e. while the logging or SDK lock is held: logging there (the
    # goLogs handler is part of the logging tree) or shutting the SDK down would
    # then try to take the same non-reentrant lock and self-deadlock. The log
    # line and the SDK flush/close happen on the normal path below instead.
    stop = threading.Event()
    stop_signal = {"number": 0}

    def _request_stop(signum, frame):  # noqa: ARG001 - signal handler signature
        stop_signal["number"] = signum
        stop.set()

    signal.signal(signal.SIGTERM, _request_stop)
    signal.signal(signal.SIGINT, _request_stop)

    # The HTTP server runs in a worker thread, so the main thread can wait for
    # the flag and then do the shutdown work outside the signal handler.
    server = make_server(host or "127.0.0.1", int(port or 8082), app, threaded=True)
    serving = threading.Thread(target=server.serve_forever, name="py-pricing-http")
    serving.start()

    log.info("py-pricing listening", extra={"addr": LISTEN, "service": SERVICE})
    # Bounded wait: it keeps the main thread interruptible on every supported
    # Python version (a bare wait() may block the handler on older ones).
    while not stop.wait(0.5):
        pass

    log.info("py-pricing shutting down", extra={"signal": stop_signal["number"]})
    # Graceful stop: no new connections are accepted, serve_forever returns,
    # then the SDK is flushed and closed so the last records are not lost.
    server.shutdown()
    serving.join()
    golog.shutdown(timeout=3.0)


if __name__ == "__main__":
    main()
