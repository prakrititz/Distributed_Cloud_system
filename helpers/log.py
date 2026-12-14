"""Logging for the controller and the workers.

Every interesting thing that happens is ONE log record with a name (the
"event", e.g. upload.done, worker.down, auth.failed), a short message and a
few fields (object_id, client, bytes, ...):

    log_event("upload.done", f"'{name}': {size} bytes", object_id=oid, bytes=size)

How it is written depends on LOG_FORMAT:

    text (default)  what a person reads in a terminal, as before:
                        [upload] 'a.txt': 1200 bytes
    json            one JSON object per line, for the ELK stack (the images
                    and Kubernetes use this). Filebeat picks the lines up,
                    Logstash parses them, and every field can be searched and
                    charted in Kibana:
                        {"@timestamp": "...", "level": "info", "service": "controller",
                         "event": "upload.done", "message": "...", "object_id": "...", ...}

Security-relevant events carry security=true, so they can be sent to their
own index and dashboard. API keys and request bodies are never logged.

LOG_LEVEL (default INFO) chooses how much: DEBUG adds the per-request lines
of health checks and heartbeats.
"""
import json
import logging
import os
import sys
import time

from helpers import version

LOGGER_NAME = "objstore"
_logger = logging.getLogger(LOGGER_NAME)

# Who is logging, filled in by configure(): the program (controller, worker),
# the worker's id, and in text mode the [prefix] to use (a worker uses its id).
_context = {"service": os.environ.get("SERVICE_NAME", "objstore"), "node": None, "prefix": None}

# Fields every JSON line has; an event's own fields never overwrite them.
_CORE = ("@timestamp", "level", "service", "node", "version", "event", "message")


def _timestamp(created: float) -> str:
    """ISO 8601 in UTC with milliseconds, the format Elasticsearch reads as a date."""
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(created)) + f".{int(created % 1 * 1000):03d}Z"


def _event_of(record: logging.LogRecord) -> str:
    """The record's event name. A record from a library (waitress, gunicorn,
    ...) has none: it is named after its logger."""
    return getattr(record, "event", None) or record.name


class JsonFormatter(logging.Formatter):
    """One JSON object per line."""

    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "@timestamp": _timestamp(record.created),
            "level": record.levelname.lower(),
            "service": _context["service"],
            "node": _context["node"],
            "version": version.VERSION,
            "event": _event_of(record),
            "message": record.getMessage(),
        }
        for key, value in (getattr(record, "fields", None) or {}).items():
            if value is not None and key not in _CORE:
                entry[key] = value
        if record.exc_info:
            entry["error"] = self.formatException(record.exc_info)
        return json.dumps({k: v for k, v in entry.items() if v is not None}, default=str, ensure_ascii=False)


class TextFormatter(logging.Formatter):
    """'[prefix] message', like the print() lines the project always had. The
    prefix is the worker's id on a worker, else the first part of the event
    name (upload.done -> [upload]), or the program for its start and stop
    (service.start -> [controller])."""

    def format(self, record: logging.LogRecord) -> str:
        category = _event_of(record).split(".")[0]
        prefix = _context["prefix"] or (_context["service"] if category == "service" else category)
        text = f"[{prefix}] {record.getMessage()}"
        if record.exc_info:
            text += "\n" + self.formatException(record.exc_info)
        return text


def formatter_from_env() -> logging.Formatter:
    """The formatter LOG_FORMAT asks for (json or text)."""
    return JsonFormatter() if os.environ.get("LOG_FORMAT", "text").strip().lower() == "json" else TextFormatter()


class _StdoutHandler(logging.StreamHandler):
    """Writes to whatever sys.stdout is at the moment of writing, not the one
    it was when the handler was made (pytest swaps sys.stdout per test)."""

    def emit(self, record):
        self.stream = sys.stdout
        super().emit(record)


def configure(service: str, node: str = None, text_prefix: str = None) -> None:
    """Set up logging for this program: one handler on stdout (containers log
    to stdout; Docker and Kubernetes keep it, Filebeat ships it), in the
    format LOG_FORMAT asks for. Libraries only get through with warnings and
    errors. Calling it again replaces the earlier setup."""
    _context.update(service=service, node=node, prefix=text_prefix)
    root = logging.getLogger()
    for handler in [h for h in root.handlers if getattr(h, "_objstore", False)]:
        root.removeHandler(handler)
    handler = _StdoutHandler()
    handler._objstore = True
    handler.setFormatter(formatter_from_env())
    root.addHandler(handler)
    root.setLevel(logging.WARNING)
    _logger.setLevel(os.environ.get("LOG_LEVEL", "INFO").strip().upper() or "INFO")
    # Flask's development server logs every request itself; the access log
    # below does that now, in the same format as everything else.
    logging.getLogger("werkzeug").setLevel(logging.WARNING)


def log_event(event: str, message: str, level: int = logging.INFO, exc_info=None, **fields) -> None:
    """Log one event. Fields that are None are left out."""
    _logger.log(level, message, exc_info=exc_info, extra={"event": event, "fields": fields})


def security_event(event: str, message: str, level: int = logging.WARNING, **fields) -> None:
    """An event that matters for security (a wrong key, a refused request, a
    damaged chunk): marked security=true, so it lands on the security dashboard."""
    log_event(event, message, level=level, security=True, **fields)


def install_access_log(app, quiet_paths=(), who=None) -> None:
    """Log every request a Flask app answers: method, path, the route it
    matched (/api/v1/objects/<object_id>, the same for every object, so it can
    be counted), status, time taken, bytes, the client and its address.
    A streamed response (a download) is logged when it has been sent, so the
    time includes sending it. Requests to quiet_paths (health checks,
    heartbeats: several a second, all alike) are logged at DEBUG only.

    `who` returns the authenticated client of the current request, if any.
    Call this before the app's other before_request functions, so the clock
    starts even for a request one of them refuses."""
    from flask import g, request

    @app.before_request
    def _start_clock():
        g._access_started = time.perf_counter()

    @app.after_request
    def _log_request(response):
        started = g.get("_access_started")
        status = response.status_code
        fields = {
            "method": request.method,
            "path": request.path,
            "route": request.url_rule.rule if request.url_rule is not None else None,
            "status": status,
            "client": who() if who else None,
            "remote_addr": request.remote_addr,
            "bytes_in": request.content_length,
            "bytes_out": response.content_length,
        }
        if request.path in quiet_paths:
            level = logging.DEBUG
        else:
            level = logging.ERROR if status >= 500 else logging.WARNING if status >= 400 else logging.INFO

        def write():
            if started is not None:
                fields["duration_ms"] = round((time.perf_counter() - started) * 1000, 1)
            log_event("http.request", f"{fields['method']} {fields['path']} {status}", level=level, **fields)

        if not _logger.isEnabledFor(level):
            return response
        if response.is_streamed:
            response.call_on_close(write)
        else:
            write()
        return response
