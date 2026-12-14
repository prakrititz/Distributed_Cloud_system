"""Which build of the code is running.

The values are baked into each image when it is built (the Dockerfiles turn
build arguments into environment variables; the Jenkins pipeline passes the
build number and the git commit). Run from a checkout, they say "dev".

Shown at GET /version on the controller and the workers, written into every
JSON log line, and reported by every worker to the controller, so during a
rolling update you can see which workers already run the new version.
"""
import os

VERSION = os.environ.get("APP_VERSION", "").strip() or "dev"
COMMIT = os.environ.get("GIT_COMMIT", "").strip() or "unknown"
BUILD = os.environ.get("BUILD_NUMBER", "").strip() or None
BUILT_AT = os.environ.get("BUILD_DATE", "").strip() or None


def info(service: str) -> dict:
    """{service, version, commit, build, built_at} for GET /version."""
    return {"service": service, "version": VERSION, "commit": COMMIT, "build": BUILD, "built_at": BUILT_AT}
