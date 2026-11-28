"""Build the Kibana dashboard "Anomaly A" (Hajer) as a saved-objects file: hajer_anomaly_a.ndjson.

Data: index psiem-host-anomaly-scores, written by the team sink (Ghada): python -m stream.sink_elasticsearch host.anomaly-scores-a psiem-host-anomaly-scores
The charts use orig_timestamp (the time in the dataset), because the 10 s windows of a replay all reach Kafka within
minutes, whatever dataset day they come from. The dashboard stores the time range of the demo data
(LANL days 11 to 13 = 1970-01-12 to 1970-01-14), so it opens on the right days.

Import:  Kibana > Stack Management > Saved Objects > Import, or
  python -m tools.make_anomaly_a_dashboard --import     (needs Kibana at KIBANA_URL, default http://localhost:5601)
"""
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "..", "dashboards", "hajer_anomaly_a.ndjson")
INDEX = "psiem-host-anomaly-scores"
THRESHOLD = 0.996243           # alert score of the model (data/model_a_final.joblib)
TIME_FROM, TIME_TO = "1970-01-11T00:00:00.000Z", "1970-01-15T00:00:00.000Z"
NOW = "2026-11-21T12:00:00.000Z"
RED = "#E7664C"
GREY = "#98A2B3"
BLUE = "#4C78A8"

META = {"coreMigrationVersion": "8.8.0", "created_at": NOW, "updated_at": NOW, "managed": False}


def col_hist(label="Dataset time (hourly)"):
    return {"customLabel": True, "dataType": "date", "isBucketed": True, "label": label, "operationType": "date_histogram",
            "params": {"dropPartials": False, "includeEmptyRows": True, "interval": "1h"}, "scale": "interval",
            "sourceField": "orig_timestamp"}


def col_metric(label, op, field, query=None):
    c = {"customLabel": True, "dataType": "number", "isBucketed": False, "label": label, "operationType": op,
         "scale": "ratio", "sourceField": field, "params": {"emptyAsNull": True}}
    if op in ("max", "sum", "average"):
        c["params"] = {}
    if query:
        c["filter"] = {"language": "kuery", "query": query}
    return c


def col_terms(field, label, size, order_by_col):
    return {"customLabel": True, "dataType": "string", "isBucketed": True, "label": label, "operationType": "terms",
            "scale": "ordinal", "sourceField": field,
            "params": {"size": size, "orderBy": {"type": "column", "columnId": order_by_col}, "orderDirection": "desc",
                       "otherBucket": False, "missingBucket": False, "parentFormat": {"id": "terms"}}}


def lens(obj_id, title, description, visualization_type, columns, order, visualization, query="model : \"A\""):
    state = {
        "adHocDataViews": {},
        "datasourceStates": {"formBased": {"layers": {"layer1": {"columnOrder": order, "columns": columns,
                                                                  "incompleteColumns": {}}}}},
        "filters": [], "internalReferences": [], "query": {"language": "kuery", "query": query},
        "visualization": visualization,
    }
    return {**META, "typeMigrationVersion": "8.9.0", "type": "lens", "id": obj_id,
            "attributes": {"title": title, "description": description, "visualizationType": visualization_type, "state": state},
            "references": [{"id": INDEX, "name": "indexpattern-datasource-layer-layer1", "type": "index-pattern"}]}


def xy(accessors, series_type, colors, split=None, extra_layers=None, y_title=None):
    layer = {"accessors": accessors, "layerId": "layer1", "layerType": "data", "seriesType": series_type, "xAccessor": "x",
             "yConfig": [{"color": c, "forAccessor": a} for a, c in zip(accessors, colors) if c]}
    if split:
        layer["splitAccessor"] = split
    v = {"axisTitlesVisibilitySettings": {"x": True, "yLeft": True, "yRight": True}, "fittingFunction": "None",
         "layers": [layer], "legend": {"isVisible": True, "position": "bottom"}, "preferredSeriesType": series_type,
         "valueLabels": "hide"}
    if y_title:
        v["yTitle"] = y_title
    return v


def build():
    objs = [{**META, "typeMigrationVersion": "8.0.0", "type": "index-pattern", "id": INDEX, "references": [],
             "attributes": {"allowHidden": False, "fieldAttrs": "{}", "fieldFormatMap": "{}", "fields": "[]",
                            "name": "Host anomaly scores", "runtimeFieldMap": "{}", "sourceFilters": "[]",
                            "timeFieldName": "orig_timestamp", "title": INDEX}}]

    # 1. table of the hosts with the most unusual windows
    objs.append(lens(
        "psiem-anomaly-a-top-hosts", "Hosts with the most unusual windows",
        "Number of 10 s windows of each host that reached the alert threshold in the time range, after the "
        "warm-up day (the highest score is 1 for almost every host, so the count is what tells hosts apart).",
        "lnsDatatable",
        {"host": col_terms("host", "Host", 15, "n"),
         "n": col_metric("Unusual windows", "count", "___records___", "anomaly : true")},
        ["host", "n"],
        {"columns": [{"columnId": "host"}, {"columnId": "n"}], "layerId": "layer1", "layerType": "data"}))

    # 3. score over time of the hosts the red team attacked + the alert threshold as a line
    score_cols = {"x": col_hist(), "split": col_terms("host", "Host", 3, "best"),
                  "best": col_metric("Highest score in the hour", "max", "score")}
    score_vis = xy(["best"], "line", [None], split="split", y_title="Anomaly score (0 to 1)")
    score = lens("psiem-anomaly-a-score-over-time", "Anomaly score of the 3 hosts attacked by the red team",
                 "Highest score of each hour for C17693, C22409 and C19932 (the LANL red team hosts); an hour appears "
                 "only when the host had events. The dashed line is the alert threshold of the model.",
                 "lnsXY", score_cols, ["x", "split", "best"], score_vis,
                 query="model : \"A\" and host : (\"C17693\" or \"C22409\" or \"C19932\")")
    score["attributes"]["state"]["datasourceStates"]["formBased"]["layers"]["layer2"] = {
        "columnOrder": ["thr"], "incompleteColumns": {},
        "columns": {"thr": {"customLabel": True, "dataType": "number", "isBucketed": False, "isStaticValue": True,
                            "label": f"Alert threshold ({THRESHOLD})", "operationType": "static_value", "scale": "ratio",
                            "params": {"value": str(THRESHOLD)}}}}
    score_vis["layers"].append({"layerId": "layer2", "layerType": "referenceLine", "accessors": ["thr"],
                                "yConfig": [{"forAccessor": "thr", "color": RED, "lineWidth": 2, "lineStyle": "dashed",
                                             "axisMode": "left"}]})
    score["references"].append({"id": INDEX, "name": "indexpattern-datasource-layer-layer2", "type": "index-pattern"})
    objs.append(score)

    # 4. unusual windows per hour
    objs.append(lens(
        "psiem-anomaly-a-unusual-over-time", "Unusual windows per hour",
        "How many 10 s windows reached the alert threshold in each hour (no alerts on the first day: warm-up).",
        "lnsXY",
        {"x": col_hist(), "n": col_metric("Unusual windows", "count", "___records___", "anomaly : true")},
        ["x", "n"], xy(["n"], "bar", [RED], y_title="Windows")))

    # 5. event rate per hour for the 5 hosts with the most events
    objs.append(lens(
        "psiem-anomaly-a-event-rate", "Event rate per host",
        "Events per hour (source events of the 10 s windows) of the 5 hosts with the most events.", "lnsXY",
        {"x": col_hist(), "split": col_terms("host", "Host", 5, "events"),
         "events": col_metric("Events", "sum", "count")},
        ["x", "split", "events"], xy(["events"], "line", [None], split="split", y_title="Events per hour")))

    panels = [("psiem-anomaly-a-top-hosts", 0, 0, 24, 15), ("psiem-anomaly-a-unusual-over-time", 24, 0, 24, 15),
              ("psiem-anomaly-a-score-over-time", 0, 15, 24, 15), ("psiem-anomaly-a-event-rate", 24, 15, 24, 15)]
    objs.append({
        **META, "typeMigrationVersion": "10.3.0", "type": "dashboard", "id": "psiem-anomaly-a-dashboard",
        "attributes": {
            "title": "Anomaly A: event rates and anomaly scores",
            "description": "Hajer, LANL host anomaly detection (autoencoder). Scores of every 10 s host window from "
                           "host.anomaly-scores-a. Time = dataset time. Alerts need unusual windows in 2 different "
                           "hours of one day; the first day is a warm-up with no alerts.",
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})},
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True,
                                       "syncTooltips": False, "hidePanelTitles": False}),
            "panelsJSON": json.dumps([{"type": "lens", "panelIndex": str(i), "embeddableConfig": {"enhancements": {}},
                                       "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(i)},
                                       "panelRefName": f"panel_{i}"} for i, (_, x, y, w, h) in enumerate(panels, 1)]),
            "timeRestore": True, "timeFrom": TIME_FROM, "timeTo": TIME_TO,
            "refreshInterval": {"pause": True, "value": 60000},
        },
        "references": [{"id": pid, "name": f"{i}:panel_{i}", "type": "lens"} for i, (pid, *_r) in enumerate(panels, 1)],
    })
    return objs


def main():
    objs = build()
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        for o in objs:
            f.write(json.dumps(o, separators=(",", ":")) + "\n")
    print(f"wrote {len(objs)} saved objects to {OUT}")
    if "--import" in sys.argv:
        url = os.getenv("KIBANA_URL", "http://localhost:5601") + "/api/saved_objects/_import?overwrite=true"
        out = subprocess.run(["curl", "-s", "-X", "POST", url, "-H", "kbn-xsrf: true", "-F", f"file=@{OUT}"],
                             capture_output=True, text=True)
        print(out.stdout or out.stderr)


if __name__ == "__main__":
    main()
