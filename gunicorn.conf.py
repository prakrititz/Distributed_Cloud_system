"""How the controller is served in its image: gunicorn, a production web
server, instead of Flask's development server (`python app.py`, still fine
for running it by hand).

    gunicorn -c gunicorn.conf.py app:app

ONE process with many threads. The controller keeps its state in memory (the
workers' heartbeats, the transfer slots, the rate limits, the chunk cache), so
a second process would be a second controller that knows nothing of the
first. The threads let many uploads and downloads run at once: each one holds
a thread while it streams, so there are MAX_TRANSFERS of them plus room for
everything else (heartbeats above all: a controller too busy to hear them
would think the workers are down).

The "gthread" worker hands the request body to the app as it arrives, so a
raw upload still reaches the storage workers chunk by chunk while the client
is sending it.

Stopping (docker stop, Kubernetes replacing the pod): gunicorn stops taking
new connections and lets running requests finish, for up to GRACEFUL_TIMEOUT
seconds.

Settings (environment): HOST, PORT, CONTROLLER_THREADS (default
MAX_TRANSFERS + 32), GRACEFUL_TIMEOUT (default 30), LOG_FORMAT.
"""
import os
import sys

# This file is read before gunicorn imports the app, from wherever gunicorn
# is installed: make the project's packages importable.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("SERVICE_NAME", "controller")

from config import MAX_TRANSFERS  # noqa: E402  (needs the path above)

bind = f"{os.environ.get('HOST', '0.0.0.0')}:{os.environ.get('PORT', '5000')}"  # nosec B104: in a container; HOST narrows it
workers = 1
worker_class = "gthread"
threads = int(os.environ.get("CONTROLLER_THREADS", MAX_TRANSFERS + 32))
graceful_timeout = int(os.environ.get("GRACEFUL_TIMEOUT", 30))
keepalive = 75                      # longer than a load balancer keeps an idle connection
limit_request_line = 8190           # a raw upload's metadata travels in the query string

# gunicorn's own messages (starting, stopping, a worker that died) in the same
# format as the controller's (helpers/log.py). Its access log stays off: the
# app logs every request itself, with the client and the route.
logconfig_dict = {
    "version": 1,
    "disable_existing_loggers": False,
    "formatters": {"objstore": {"()": "helpers.log.formatter_from_env"}},
    "handlers": {"objstore": {"class": "logging.StreamHandler", "formatter": "objstore",
                              "stream": "ext://sys.stdout"}},
    "root": {"level": "WARNING", "handlers": []},     # the app adds its own (helpers.log.configure)
    "loggers": {
        "gunicorn.error": {"level": "INFO", "handlers": ["objstore"], "propagate": False},
        "gunicorn.access": {"level": "WARNING", "handlers": ["objstore"], "propagate": False},
    },
}


def post_worker_init(worker):
    """The app is loaded and about to serve: start automatic repair and log
    what is running (the same as `python app.py` does)."""
    import app as controller
    controller.on_start("gunicorn")


def worker_exit(server, worker):
    """The controller's process has ended (stopped, or failed to start: then
    gunicorn's own lines before this one say why)."""
    from helpers.log import log_event
    log_event("service.stop", "controller process exited")
