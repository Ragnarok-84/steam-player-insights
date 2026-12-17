import json

from dashboards.setup_kibana import PANELS, saved_objects


def test_realtime_windows_and_weighted_positive_ratio():
    reviews = PANELS["d3_reviews_5m"]
    aggs = reviews["data"]["url"]["body"]["aggs"]["x"]
    assert aggs["date_histogram"]["fixed_interval"] == "5m"
    assert reviews["encoding"]["x2"]["field"] == "window_end"

    positive = PANELS["d3_positive_60m"]
    aggs = positive["data"]["url"]["body"]["aggs"]["x"]
    assert aggs["date_histogram"]["fixed_interval"] == "5m"
    assert aggs["aggs"]["pos"]["sum"]["field"] == "positive_count_window"
    assert aggs["aggs"]["tot"]["sum"]["field"] == "review_count_window"
    assert positive["encoding"]["y"]["field"] == "positive_pct"


def test_ccu_marks_missing_days_and_exported_spec():
    ccu = PANELS["d2_ccu"]
    assert ccu["mark"]["point"] is True
    assert ccu["data"]["url"]["body"]["aggs"]["x"]["date_histogram"]["min_doc_count"] == 0
    obj = next(o for o in saved_objects() if o["type"] == "visualization" and o["id"] == "d2_ccu")
    spec = json.loads(json.loads(obj["attributes"]["visState"])["params"]["spec"])
    assert spec == {k: v for k, v in ccu.items() if k != "title"}
