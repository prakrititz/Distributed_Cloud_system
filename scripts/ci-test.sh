#!/usr/bin/env bash
# Run the tests in a clean Python container, as the Jenkins pipeline does:
#
#     scripts/ci-test.sh "not cluster" reports/junit-unit.xml     the fast ones
#     scripts/ci-test.sh "cluster" reports/junit-cluster.xml      real processes
#     scripts/ci-test.sh "" reports/junit.xml                     all of them
#
# The first argument is a pytest marker expression (pytest.ini), the second
# where the JUnit report goes (inside this folder). The code is copied into
# the container, so the run leaves no files behind but the report; it runs as
# you, so the report is yours.
#
# Settings (environment):
#   PY_IMAGE   the Python image (default: python:3.11-slim, like the images)
#   CACHE      a folder where pip keeps its downloads between runs
#              (default: ~/.cache/object-store-ci)
set -euo pipefail

cd "$(dirname "$0")/.."

marker="${1:-}"
junit="${2:-reports/junit.xml}"
image="${PY_IMAGE:-python:3.11-slim}"
cache="${CACHE:-$HOME/.cache/object-store-ci}"

case "$junit" in
    /*|*..*) echo "the report must be a path inside this folder: $junit" >&2; exit 2 ;;
esac
mkdir -p "$(dirname "$junit")" "$cache/pip"

docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp \
    -e PIP_CACHE_DIR=/pip-cache -v "$cache/pip":/pip-cache -v "$PWD":/src -w /tmp "$image" sh -c '
        set -e
        pip install --quiet --user --disable-pip-version-check --no-warn-script-location -r /src/requirements-dev.txt
        mkdir /tmp/work
        tar -C /src --exclude=./.git --exclude=./reports --exclude=./.deploy -cf - . | tar -C /tmp/work -xf -
        cd /tmp/work
        python -m pytest -q -p no:cacheprovider ${1:+-m "$1"} --junitxml="/src/$2"
    ' sh "$marker" "$junit"
