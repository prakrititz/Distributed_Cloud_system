"""Writes dashboards.ndjson: the Kibana data view, visualizations, saved
searches and the two dashboards of the object store, which the Ansible role
elk imports into Kibana.

    python3 elk/kibana/build_dashboards.py          # writes elk/kibana/dashboards.ndjson

Change the dashboards here, not in the .ndjson (tests/test_elk.py checks that
the file is what this script writes). Every panel reads the data view
objstore-* (Logstash's indices); the fields are the JSON fields the services
log, under app.* (helpers/log.py, web/nginx/default.conf.template).
"""
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "dashboards.ndjson")

DATA_VIEW = "objstore"
# The versions of the saved-object formats written here (Kibana 9.5)
CORE_VERSION = "8.8.0"
LENS_VERSION = "8.9.0"
SEARCH_VERSION = "10.7.0"
DASHBOARD_VERSION = "10.3.0"
INDEX_PATTERN_VERSION = "8.0.0"

LAYER = "layer1"
CONTROLLER_REQUESTS = 'app.event : "http.request" and app.service : "controller"'


# --- Lens columns ----------------------------------------------------------

def over_time():
    return {"label": "@timestamp", "dataType": "date", "operationType": "date_histogram",
            "sourceField": "@timestamp", "isBucketed": True, "scale": "interval",
            "params": {"interval": "auto", "includeEmptyRows": True, "dropPartials": False}}


def top(field, label, order_by, size=10, number=False, other=True):
    return {"label": label, "customLabel": True, "dataType": "number" if number else "string",
            "operationType": "terms", "sourceField": field, "isBucketed": True, "scale": "ordinal",
            "params": {"size": size, "orderBy": {"type": "column", "columnId": order_by},
                       "orderDirection": "desc", "otherBucket": other, "missingBucket": False,
                       "parentFormat": {"id": "terms"}, "include": [], "exclude": [],
                       "includeIsRegex": False, "excludeIsRegex": False}}


def count(label):
    return {"label": label, "customLabel": True, "dataType": "number", "operationType": "count",
            "sourceField": "___records___", "isBucketed": False, "scale": "ratio",
            "params": {"emptyAsNull": False}}


def metric(operation, field, label, fmt=None, **params):
    column = {"label": label, "customLabel": True, "dataType": "number", "operationType": operation,
              "sourceField": field, "isBucketed": False, "scale": "ratio",
              "params": {"emptyAsNull": True, **params}}
    if fmt:
        column["params"]["format"] = fmt
    return column


BYTES = {"id": "bytes", "params": {"decimals": 1}}
MILLISECONDS = {"id": "number", "params": {"decimals": 0, "suffix": " ms"}}


# --- saved objects ---------------------------------------------------------

def lens(object_id, title, columns, visualization, vis_type, query="", description=""):
    return {
        "type": "lens", "id": object_id,
        "attributes": {
            "title": title, "description": description, "visualizationType": vis_type,
            "state": {
                "datasourceStates": {"formBased": {"layers": {LAYER: {
                    "columns": columns, "columnOrder": list(columns), "incompleteColumns": {}}}}},
                "visualization": visualization,
                "query": {"query": query, "language": "kuery"},
                "filters": [], "internalReferences": [], "adHocDataViews": {},
            },
        },
        "references": [{"type": "index-pattern", "id": DATA_VIEW,
                        "name": f"indexpattern-datasource-layer-{LAYER}"}],
        "coreMigrationVersion": CORE_VERSION, "typeMigrationVersion": LENS_VERSION,
    }


def xy(object_id, title, columns, x, ys, split=None, series="bar_stacked", query="", description=""):
    layer = {"layerId": LAYER, "layerType": "data", "seriesType": series, "xAccessor": x, "accessors": ys}
    if split:
        layer["splitAccessor"] = split
    visualization = {"legend": {"isVisible": True, "position": "right"}, "valueLabels": "hide",
                     "fittingFunction": "Zero", "preferredSeriesType": series, "layers": [layer]}
    return lens(object_id, title, columns, visualization, "lnsXY", query, description)


# Deploys, chaos gates and rollbacks (written by the Ansible role deploy_marker
# as app.service "pipeline") drawn as vertical lines on the time charts
MARKERS = "markers"
MARKER_KINDS = [
    ("deploys", "Deploy", 'app.event : "deploy.done"', "#6092C0", "triangle"),
    ("gates-passed", "Chaos gate passed", 'app.event : "chaos.passed"', "#54B399", "starFilled"),
    ("gates-failed", "Chaos gate failed / rolled back", 'app.event : ("chaos.failed" or "deploy.rolled_back")',
     "#E7664C", "alert"),
]
PIPELINE = 'app.service : "pipeline"'


def with_markers(obj):
    """Add the deploy markers to a Lens chart whose x axis is time."""
    obj["attributes"]["state"]["visualization"]["layers"].append({
        "layerId": MARKERS, "layerType": "annotations", "persistanceType": "byValue",
        "ignoreGlobalFilters": True,
        "annotations": [{
            "type": "query", "id": key, "label": label, "key": {"type": "point_in_time"},
            "timeField": "@timestamp", "filter": {"type": "kibana_query", "query": query, "language": "kuery"},
            "extraFields": ["app.version", "app.from_version", "app.reason", "app.build"],
            "textVisibility": True, "textField": "app.version", "color": color, "icon": icon,
            "lineStyle": "dashed" if key != "deploys" else "solid", "lineWidth": 2, "isHidden": False,
        } for key, label, query, color, icon in MARKER_KINDS]})
    obj["references"].append({"type": "index-pattern", "id": DATA_VIEW,
                              "name": f"xy-visualization-layer-{MARKERS}"})
    return obj


def tile(object_id, title, label, query, description=""):
    columns = {"m": count(label)}
    visualization = {"layerId": LAYER, "layerType": "data", "metricAccessor": "m"}
    return lens(object_id, title, columns, visualization, "lnsMetric", query, description)


def table(object_id, title, columns, query="", description=""):
    visualization = {"layerId": LAYER, "layerType": "data", "columns": [{"columnId": c} for c in columns]}
    return lens(object_id, title, columns, visualization, "lnsDatatable", query, description)


def saved_search(object_id, title, query, columns):
    source = {"query": {"query": query, "language": "kuery"}, "filter": [],
              "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"}
    return {
        "type": "search", "id": object_id,
        "attributes": {"title": title, "description": "", "columns": columns,
                       "sort": [["@timestamp", "desc"]], "grid": {}, "hideChart": False,
                       "isTextBasedQuery": False,
                       "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(source)}},
        "references": [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                        "type": "index-pattern", "id": DATA_VIEW}],
        "coreMigrationVersion": CORE_VERSION, "typeMigrationVersion": SEARCH_VERSION,
    }


def dashboard(object_id, title, description, rows):
    """rows: lists of (saved object, width, height); the widths of a row add up to 48."""
    panels, references, y = [], [], 0
    for row in rows:
        x = 0
        for obj, width, height in row:
            n = str(len(panels) + 1)
            panels.append({"type": obj["type"], "panelIndex": n, "panelRefName": f"panel_{n}",
                           "gridData": {"x": x, "y": y, "w": width, "h": height, "i": n},
                           "embeddableConfig": {"enhancements": {}}})
            references.append({"name": f"panel_{n}", "type": obj["type"], "id": obj["id"]})
            x += width
        assert x == 48, f"{title}: a row is {x} wide"
        y += max(h for _, _, h in row)
    return {
        "type": "dashboard", "id": object_id,
        "attributes": {
            "title": title, "description": description,
            "panelsJSON": json.dumps(panels), "optionsJSON": json.dumps(
                {"useMargins": True, "syncColors": True, "syncCursor": True, "syncTooltips": True,
                 "hidePanelTitles": False}),
            "timeRestore": True, "timeFrom": "now-1h", "timeTo": "now",
            "refreshInterval": {"pause": False, "value": 10000},
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
                {"query": {"query": "", "language": "kuery"}, "filter": []})},
        },
        "references": references,
        "coreMigrationVersion": CORE_VERSION, "typeMigrationVersion": DASHBOARD_VERSION,
    }


# --- the panels ------------------------------------------------------------

data_view = {
    "type": "index-pattern", "id": DATA_VIEW,
    "attributes": {"title": "objstore-*", "name": "Object store logs", "timeFieldName": "@timestamp"},
    "references": [], "coreMigrationVersion": CORE_VERSION, "typeMigrationVersion": INDEX_PATTERN_VERSION,
}

# operations
requests_tile = tile("objstore-requests", "Requests (controller)", "Requests", CONTROLLER_REQUESTS)
errors_tile = tile("objstore-server-errors", "Server errors (5xx)", "5xx responses",
                   'app.event : "http.request" and app.status >= 500')
workers_down_tile = tile("objstore-workers-down", "Workers that went down", "worker.down",
                         'app.event : "worker.down"')
repaired_tile = tile("objstore-chunks-repaired", "Chunks repaired", "chunks copied again",
                     'app.event : "repair.chunk_repaired"')

by_route = xy("objstore-requests-by-route", "Requests by route and status",
              {"route": top("app.route", "Route", "n"), "status": top("app.status", "Status", "n", number=True),
               "n": count("Requests")},
              x="route", ys=["n"], split="status", query=CONTROLLER_REQUESTS)

latency = with_markers(xy("objstore-latency-p95", "Latency, 95th percentile (ms)",
             {"t": over_time(), "service": top("app.service", "Service", "p95", size=5, other=False),
              "p95": metric("percentile", "app.duration_ms", "p95 latency", MILLISECONDS, percentile=95)},
             x="t", ys=["p95"], split="service", series="line", query='app.event : "http.request"',
             description="web: the whole request as the browser sees it; controller: the API; "
                         "worker: storing or sending one chunk"))

traffic = with_markers(xy("objstore-bytes", "Bytes uploaded and downloaded",
             {"t": over_time(), "in": metric("sum", "app.bytes_in", "Uploaded", BYTES),
              "out": metric("sum", "app.bytes_out", "Downloaded", BYTES)},
             x="t", ys=["in", "out"], series="area", query=CONTROLLER_REQUESTS))

versions = with_markers(xy("objstore-versions", "Versions running (log lines per version)",
              {"t": over_time(), "v": top("app.version", "Version", "n", size=5, other=False),
               "n": count("Log lines")},
              x="t", ys=["n"], split="v", query="app.version : *",
              description="During a rollout the new version takes over from the old one"))

worker_events = with_markers(xy("objstore-worker-events", "Workers going down and coming back",
                   {"t": over_time(), "e": top("app.event", "Event", "n", size=2, other=False),
                    "n": count("Events")},
                   x="t", ys=["n"], split="e", query='app.event : ("worker.down" or "worker.up")'))

repairs = with_markers(xy("objstore-repairs", "Repairs",
             {"t": over_time(), "e": top("app.event", "Event", "n", size=5, other=False), "n": count("Events")},
             x="t", ys=["n"], split="e",
             query='app.event : ("repair.chunk_repaired" or "repair.chunk_unrecoverable" or "repair.done" '
                   'or "auto_repair.ran")'))

deploys_tile = tile("objstore-deploys", "Deploys", "versions deployed", 'app.event : "deploy.done"')
gates_passed_tile = tile("objstore-gates-passed", "Chaos gates passed", "worker killed, no byte lost",
                         'app.event : "chaos.passed"')
gates_failed_tile = tile("objstore-gates-failed", "Chaos gates failed", "the deploy was rejected",
                         'app.event : "chaos.failed"')
rollbacks_tile = tile("objstore-rollbacks", "Rollbacks", "previous version restored",
                      'app.event : "deploy.rolled_back"')
pipeline_search = saved_search("objstore-pipeline", "Deploys, chaos gates and rollbacks", PIPELINE,
                               ["app.event", "app.version", "app.from_version", "app.build", "message"])

warnings_search = saved_search("objstore-warnings", "Warnings and errors",
                               'app.level : ("warning" or "error" or "critical")',
                               ["app.service", "app.event", "message", "kubernetes.pod.name"])

# security
SECURITY = "app.security : true"
failed_tile = tile("objstore-auth-failed", "Failed sign-ins", "wrong or missing key", 'app.event : "auth.failed"')
limited_tile = tile("objstore-rate-limited", "Rate-limited", "429 responses", 'app.event : "auth.rate_limited"')
forbidden_tile = tile("objstore-forbidden", "Forbidden", "not allowed", 'app.event : "access.forbidden"')
corrupt_tile = tile("objstore-corrupt", "Corrupt chunks", "checksum mismatches", 'app.event : "chunk.corrupt"')

security_events = xy("objstore-security-events", "Security events",
                     {"t": over_time(), "e": top("app.event", "Event", "n", size=8), "n": count("Events")},
                     x="t", ys=["n"], split="e", query=SECURITY)

refused_by_client = table("objstore-refused-by-client", "401 and 429 by client",
                          {"addr": top("app.remote_addr", "Client address", "n", size=20, other=False),
                           "status": top("app.status", "Status", "n", size=3, number=True, other=False),
                           "n": count("Requests")},
                          query='app.service : "controller" and app.status : (401 or 429)',
                          description="Where wrong keys and floods come from (the address after the proxies)")

refused = xy("objstore-refused", "Requests refused (401, 403, 429)",
             {"t": over_time(), "status": top("app.status", "Status", "n", size=3, number=True, other=False),
              "n": count("Requests")},
             x="t", ys=["n"], split="status",
             query='app.event : "http.request" and app.service : "controller" and app.status : (401 or 403 or 429)')

corrupt_where = table("objstore-corrupt-where", "Corrupt chunks, by where they were found",
                      {"pod": top("kubernetes.pod.name", "Pod", "n", size=10, other=False), "n": count("Corrupt chunks")},
                      query='app.event : "chunk.corrupt"')

# upload scanning (scanner/, controller/scanning.py)
VERDICTS = 'app.event : ("scan.clean" or "scan.infected" or "scan.sensitive" or "scan.unscannable")'
scanned_tile = tile("objstore-scanned", "Uploads scanned", "verdicts given", VERDICTS)
infected_tile = tile("objstore-infected", "Infected uploads", "quarantined", 'app.event : "scan.infected"')
sensitive_tile = tile("objstore-sensitive", "Uploads with secrets", "owner only", 'app.event : "scan.sensitive"')
blocked_tile = tile("objstore-blocked", "Downloads blocked", "by a verdict", 'app.event : "download.blocked"')

verdicts = xy("objstore-verdicts", "Upload scan verdicts",
              {"t": over_time(), "v": top("app.verdict", "Verdict", "n", size=4, other=False), "n": count("Uploads")},
              x="t", ys=["n"], split="v", query=VERDICTS,
              description="What the scanner said about each upload: clean, infected (YARA rule), sensitive (secrets)")

flagged = table("objstore-flagged", "Quarantined and sensitive files",
                {"name": top("app.name", "File", "n", size=20, other=False),
                 "owner": top("app.client", "Owner", "n", size=10, other=False),
                 "verdict": top("app.verdict", "Verdict", "n", size=2, other=False),
                 "n": count("Times")},
                query='app.event : ("scan.infected" or "scan.sensitive")',
                description="Which files the scanner flagged, and whose they are (the findings are on the object)")

security_search = saved_search("objstore-security-log", "Security events", SECURITY,
                               ["app.event", "app.reason", "app.remote_addr", "app.path", "message"])

operations = dashboard(
    "objstore-operations", "Object store: operations",
    "Traffic, latency, versions, workers and repairs of the object store (logs from minikube); "
    "the lines on the charts are deploys, chaos gates and rollbacks",
    [[(requests_tile, 12, 7), (errors_tile, 12, 7), (workers_down_tile, 12, 7), (repaired_tile, 12, 7)],
     [(by_route, 24, 14), (latency, 24, 14)],
     [(traffic, 24, 14), (versions, 24, 14)],
     [(worker_events, 24, 12), (repairs, 24, 12)],
     [(deploys_tile, 12, 7), (gates_passed_tile, 12, 7), (gates_failed_tile, 12, 7), (rollbacks_tile, 12, 7)],
     [(pipeline_search, 48, 10)],
     [(warnings_search, 48, 14)]])

security = dashboard(
    "objstore-security", "Object store: security",
    "Failed sign-ins, floods, forbidden access, corrupt data and what the upload scanner found "
    "(the events logged with security: true)",
    [[(failed_tile, 12, 7), (limited_tile, 12, 7), (forbidden_tile, 12, 7), (corrupt_tile, 12, 7)],
     [(scanned_tile, 12, 7), (infected_tile, 12, 7), (sensitive_tile, 12, 7), (blocked_tile, 12, 7)],
     [(verdicts, 24, 14), (flagged, 24, 14)],
     [(security_events, 24, 14), (refused_by_client, 24, 14)],
     [(refused, 24, 12), (corrupt_where, 24, 12)],
     [(security_search, 48, 14)]])

OBJECTS = [data_view,
           requests_tile, errors_tile, workers_down_tile, repaired_tile, by_route, latency, traffic,
           versions, worker_events, repairs, deploys_tile, gates_passed_tile, gates_failed_tile, rollbacks_tile,
           pipeline_search, warnings_search,
           failed_tile, limited_tile, forbidden_tile, corrupt_tile, security_events, refused_by_client,
           refused, corrupt_where, scanned_tile, infected_tile, sensitive_tile, blocked_tile, verdicts, flagged,
           security_search,
           operations, security]


def render():
    return "".join(json.dumps(o, sort_keys=True) + "\n" for o in OBJECTS)


if __name__ == "__main__":
    with open(OUT, "w", encoding="utf-8") as f:
        f.write(render())
    print(f"wrote {len(OBJECTS)} saved objects to {os.path.relpath(OUT)}")
