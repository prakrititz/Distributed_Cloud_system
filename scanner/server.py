"""The scanner's HTTP API. The controller is its only caller (in Kubernetes a
network policy lets nothing else reach it).

    POST /scan?object_id=...&name=...   body: the file's bytes
        -> {"verdict": "clean" | "infected" | "sensitive", "findings": [...],
            "bytes": n, "duration_ms": t, "rules": "<fingerprint of the rules>"}
        413 if the body is over SCAN_MAX_BYTES
    GET /health    {"status": "ok", "rules": [...]}
    GET /version   which build runs

It reads the body block by block as it scans, keeps nothing, writes nothing
and holds no credentials: the file is untrusted, so the code that parses it
runs on its own, with as little as possible to take over.

Settings (environment): HOST, PORT (5000), SCANNER_THREADS (4),
SCAN_MAX_BYTES (1 GiB), LOG_FORMAT.

    python -m scanner.server
"""
import os
import signal
import sys
import time

from flask import Flask, jsonify, request
from waitress.server import create_server

from helpers import version
from helpers.log import configure as configure_logging, install_access_log, log_event
from scanner.engine import BLOCK, Scanner

HOST = os.environ.get("HOST", "127.0.0.1")
PORT = int(os.environ.get("PORT", "5000"))
THREADS = int(os.environ.get("SCANNER_THREADS", "4"))
MAX_BYTES = int(os.environ.get("SCAN_MAX_BYTES", str(1024 ** 3)))

configure_logging("scanner")
scanner = Scanner()
app = Flask(__name__)
install_access_log(app, quiet_paths=("/health",))


def _body_blocks(stream):
    """The request body, BLOCK bytes at a time."""
    while True:
        block = stream.read(BLOCK)
        if not block:
            return
        yield block


@app.route("/scan", methods=["POST"])
def scan():
    if request.content_length is not None and request.content_length > MAX_BYTES:
        return jsonify(error=f"Too large to scan: {request.content_length} bytes, at most {MAX_BYTES}"), 413
    started = time.monotonic()
    result = scanner.scan_stream(_body_blocks(request.stream))
    took = round((time.monotonic() - started) * 1000, 1)
    answer = dict(result.as_dict(), duration_ms=took, rules=scanner.rules_version)
    log_event("scan.done", f"{request.args.get('name', '')!r} ({result.bytes} bytes): {result.verdict}",
              object_id=request.args.get("object_id", ""), verdict=result.verdict, bytes=result.bytes,
              duration_ms=took, rules=[f["rule"] for f in result.findings if f["type"] == "malware"],
              secret_kinds=sorted({f["kind"] for f in result.findings if f["type"] == "secret"}))
    return jsonify(answer)


@app.route("/health", methods=["GET"])
def health():
    return jsonify(status="ok", rules=scanner.rule_names, rules_version=scanner.rules_version)


@app.route("/version", methods=["GET"])
def get_version():
    return jsonify(version.info("scanner"))


def stop_gracefully(signum, frame):
    log_event("service.stop", f"stopping (signal {signum})", signal=signum)
    raise SystemExit(0)


if __name__ == "__main__":
    log_event("service.start", f"version {version.VERSION} listening on {HOST}:{PORT}; rules "
              f"{', '.join(scanner.rule_names)} ({scanner.rules_version})",
              commit=version.COMMIT, build=version.BUILD, rules=scanner.rule_names,
              rules_version=scanner.rules_version)
    server = create_server(app, host=HOST, port=PORT, threads=THREADS, ident="scanner",
                           max_request_body_size=MAX_BYTES)
    signal.signal(signal.SIGTERM, stop_gracefully)
    try:
        server.run()
    except SystemExit:
        sys.exit(0)
