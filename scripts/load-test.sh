#!/usr/bin/env bash
# Load tests against the store on minikube, with k6 (pinned, in a container).
#
#   scripts/load-test.sh web [RATE] [DURATION]
#       RATE page requests per second (default 300) on web for DURATION
#       (default 3m). The autoscaler adds web pods; afterwards it waits until
#       they are back to 2. Watch it live in another terminal:
#           kubectl -n object-store get hpa web -w
#
#   scripts/load-test.sh rollout
#       Downloads, each checked byte for byte, while web and all the workers
#       are replaced one pod at a time. Fails if a single request fails.
#
# Everything goes to reports/ (not in git): k6's summary, and for web how the
# autoscaler moved (time, CPU use, pods).
#
# The rollout test signs in as client1 with the key from the cluster's Secret
# (or OBJSTORE_KEY, if set). The key is passed to k6 through the environment,
# never on a command line, and never printed.
set -euo pipefail

K6_IMAGE=grafana/k6:2.4.0
NS=object-store
ROOT=$(cd "$(dirname "$0")/.." && pwd)
REPORTS=$ROOT/reports
STAMP=$(date +%Y%m%d-%H%M%S)
mkdir -p "$REPORTS"

if [ -z "${BASE_URL:-}" ]; then
    ip=$(kubectl -n "$NS" get ingress object-store -o jsonpath='{.status.loadBalancer.ingress[0].ip}')
    [ -n "$ip" ] || { echo "The Ingress has no address yet: is the store deployed?" >&2; exit 1; }
    BASE_URL=http://$ip
fi
export BASE_URL

# k6 reads the script from stdin; the summary goes to the screen and a report.
k6() {
    local script=$1 report=$2
    docker run --rm -i --network host -e BASE_URL -e RATE -e DURATION -e OBJSTORE_KEY \
        "$K6_IMAGE" run - < "$ROOT/loadtest/$script" 2>&1 | tee "$report"
    return "${PIPESTATUS[0]}"
}

hpa_line() {
    kubectl -n "$NS" get hpa web --no-headers \
        -o custom-columns=CPU:.status.currentMetrics[0].resource.current.averageUtilization,WANTED:.status.desiredReplicas,PODS:.status.currentReplicas \
        | awk -v t="$(date +%T)" '{printf "%s  cpu %3s%% of request   pods %s -> %s\n", t, $1, $3, $2}'
}

case "${1:-}" in
web)
    export RATE=${2:-300} DURATION=${3:-3m}
    timeline=$REPORTS/hpa-$STAMP.txt
    echo "web: $RATE requests/s for $DURATION against $BASE_URL (autoscaler timeline: $timeline)"
    hpa_line | tee "$timeline"
    (while sleep 10; do hpa_line >> "$timeline"; done) &
    watcher=$!
    trap 'kill $watcher 2>/dev/null; echo; echo "Autoscaler timeline:"; cat "$timeline"' EXIT

    status=0
    k6 web.js "$REPORTS/load-web-$STAMP.txt" || status=$?

    echo
    echo "The load is over. Waiting for the autoscaler to go back to 2 pods (at most 6 min; Ctrl-C stops waiting)..."
    for _ in $(seq 36); do
        [ "$(kubectl -n "$NS" get hpa web -o jsonpath='{.status.currentReplicas}')" = 2 ] && break
        sleep 10
    done
    max=$(awk '{print $7}' "$timeline" | sort -n | tail -1)
    echo "Most web pods during the test: $max"
    exit "$status"
    ;;

rollout)
    if [ -z "${OBJSTORE_KEY:-}" ]; then
        OBJSTORE_KEY=$(kubectl -n "$NS" get secret object-store-api-keys -o jsonpath='{.data.API_KEYS}' \
            | base64 -d | tr ',' '\n' | sed -n 's/^client1=//p')
    fi
    [ -n "$OBJSTORE_KEY" ] || { echo "No key for client1 in the Secret object-store-api-keys" >&2; exit 1; }
    export OBJSTORE_KEY RATE=${RATE:-2} DURATION=${DURATION:-2m}

    echo "rollout: $RATE downloads/s for $DURATION against $BASE_URL, replacing web and the workers meanwhile"
    k6 downloads.js "$REPORTS/load-rollout-$STAMP.txt" &
    k6_pid=$!
    sleep 20                                   # downloads running before anything is replaced
    started=$(date +%s)
    kubectl -n "$NS" rollout restart deployment/web statefulset/worker
    kubectl -n "$NS" rollout status deployment/web --timeout=5m
    kubectl -n "$NS" rollout status statefulset/worker --timeout=10m
    echo "web and the workers replaced in $(( $(date +%s) - started )) s; the downloads go on until $DURATION is over"

    status=0
    wait "$k6_pid" || status=$?
    if [ "$status" = 0 ]; then
        echo "Zero downtime: no download failed while every web and worker pod was replaced."
    else
        echo "Some downloads failed (k6 exit code $status): see the report above." >&2
    fi
    exit "$status"
    ;;

*)
    sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'
    exit 2
    ;;
esac
