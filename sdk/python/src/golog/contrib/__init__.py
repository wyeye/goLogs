"""Framework adapters for the goLogs Python SDK.

Each module is importable only when its framework is installed, e.g.::

    from golog.contrib.flask import GologFlask
    GologFlask(app)

Adapters create a SERVER span per request (named ``"<METHOD> <route>"`` using
the framework's route template), extract incoming ``traceparent`` headers, set
the ``X-Trace-Id`` response header and record ``http.method``/``http.target``/
``http.status_code``.  The SERVER span is made the current ``contextvars``
context while the view/handler runs, so ``logging`` records written there carry
the request's ``trace_id``/``span_id``.  Adapters never log anything by
themselves.
"""

from __future__ import annotations

__all__ = [
    "aiohttp",
    "django",
    "flask",
    "httpx",
    "requests",
    "starlette",
    "wsgi",
]
