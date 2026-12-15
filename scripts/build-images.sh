#!/usr/bin/env bash
# Build the four images of the store with ONE version tag, and push them.
#
#     scripts/build-images.sh             build
#     scripts/build-images.sh --push      build and push to Docker Hub
#     scripts/build-images.sh --push-only push what was built before, unchanged
#     scripts/build-images.sh --dry-run   only print the docker commands
#
# The Jenkins pipeline runs this, so a build by hand and a build by Jenkins
# are tagged the same way:
#
#     <registry>/object-store-controller:<tag>   (and -worker, -client, -web, -scanner)
#
#     tag = <BUILD_NUMBER>-<commit>   in Jenkins, e.g. 42-ba4262b
#           <commit>                  by hand, e.g. ba4262b
#           <commit>-dirty            by hand with uncommitted changes (never
#                                     pushed: such an image matches no commit)
#
# Every image also gets :latest, for `docker run` by hand. Deployments always
# use the exact tag: Kubernetes only rolls out a new version when the tag in
# the manifest changes.
#
# Each image knows which build it is: the tag, the commit, the build number
# and the time go in as build arguments (GET /version, the JSON logs, the web
# page's footer), and as standard OCI labels (`docker inspect`).
#
# Settings (environment):
#   REGISTRY      Docker Hub user or registry prefix (default: anshgupta0310)
#   BUILD_NUMBER  set by Jenkins
#   GIT_COMMIT    set by Jenkins (the full hash); otherwise read from git
#   IMAGES        which images (default: "controller worker client web scanner")
#   PULL_BASE=1   pull the newest base images first (Jenkins does: security
#                 fixes in the base images reach every build)
#
# Jenkins builds, scans the images with Trivy, then pushes with --push-only:
# what reaches Docker Hub is exactly what was scanned (building again would
# give new images, if only because of the build time inside them).
#
# The last line printed is IMAGE_TAG=<tag>, for whoever runs this to pick up.
set -euo pipefail

cd "$(dirname "$0")/.."

push=0
build=1
dry_run=0
for arg in "$@"; do
    case "$arg" in
        --push) push=1 ;;
        --push-only) push=1; build=0 ;;
        --dry-run) dry_run=1 ;;
        -h|--help) sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
        *) echo "unknown option: $arg (see --help)" >&2; exit 2 ;;
    esac
done

registry="${REGISTRY:-anshgupta0310}"
images="${IMAGES:-controller worker client web scanner}"

commit="${GIT_COMMIT:-$(git rev-parse HEAD)}"
short="${commit:0:7}"
tag="${BUILD_NUMBER:+${BUILD_NUMBER}-}${short}"
if [ -z "${BUILD_NUMBER:-}" ] && [ -n "$(git status --porcelain --untracked-files=no 2>/dev/null)" ]; then
    tag="${tag}-dirty"
fi
if [ "$push" = 1 ] && [[ "$tag" == *-dirty ]]; then
    echo "refusing to push: there are uncommitted changes, so the image would match no commit" >&2
    exit 1
fi
built_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
source_url="$(git config --get remote.origin.url 2>/dev/null || true)"

pull=()
if [ "${PULL_BASE:-0}" = 1 ]; then
    pull=(--pull)
fi

run() {
    echo "+ $*"
    if [ "$dry_run" = 0 ]; then "$@"; fi
}

for image in $images; do
    [ "$build" = 1 ] || break
    name="${registry}/object-store-${image}"
    run docker build "${pull[@]}" \
        --file "Dockerfile.${image}" \
        --build-arg "APP_VERSION=${tag}" \
        --build-arg "GIT_COMMIT=${commit}" \
        --build-arg "BUILD_NUMBER=${BUILD_NUMBER:-}" \
        --build-arg "BUILD_DATE=${built_at}" \
        --label "org.opencontainers.image.title=object-store-${image}" \
        --label "org.opencontainers.image.version=${tag}" \
        --label "org.opencontainers.image.revision=${commit}" \
        --label "org.opencontainers.image.created=${built_at}" \
        --label "org.opencontainers.image.source=${source_url}" \
        --tag "${name}:${tag}" \
        --tag "${name}:latest" \
        .
done

if [ "$push" = 1 ]; then
    for image in $images; do
        name="${registry}/object-store-${image}"
        if [ "$build" = 0 ] && [ "$dry_run" = 0 ] && ! docker image inspect "${name}:${tag}" >/dev/null 2>&1; then
            echo "nothing to push: ${name}:${tag} was not built (run without --push-only)" >&2
            exit 1
        fi
        run docker push "${name}:${tag}"
        run docker push "${name}:latest"
    done
fi

echo "IMAGE_TAG=${tag}"
