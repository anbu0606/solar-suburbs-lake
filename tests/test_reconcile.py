"""PyTest for the reconciliation logic (stage 5), with fake Athena/CloudWatch."""

import pytest

from pipeline_checks import reconcile as r

MANIFEST = {"dataset": "solar_pv_installations", "rows": 2700, "non_empty_cells": 422100, "published_monthly_total": 3_900_000.0}
GOOD = {"raw_rows": 2700, "cleansed_cells": 422100, "cleansed_total": 3_900_000.0, "rejected_cells": 0}
GOOD_GLOBAL = {"null_keys": 0, "duplicate_keys": 0, "cleansed_installations": 4_100_000.0, "mart_installations": 4_100_000.0}


def test_good_dataset_and_global_pass():
    assert r.evaluate_dataset("solar_pv_installations", MANIFEST, GOOD) == []
    assert r.evaluate_global(GOOD_GLOBAL) == []


@pytest.mark.parametrize(
    "change, text",
    [
        ({"raw_rows": 2699}, "postcodes landed"),
        ({"cleansed_cells": 422000}, "published cells"),
        ({"cleansed_total": 3_899_990.0}, "CER published total"),
    ],
)
def test_each_dataset_rule(change, text):
    failures = r.evaluate_dataset("solar_pv_installations", MANIFEST, GOOD | change)
    assert len(failures) == 1 and text in failures[0]


def test_rejects_break_both_cell_count_rate_and_total():
    bad = GOOD | {"cleansed_cells": 410000, "rejected_cells": 12100, "cleansed_total": 3_800_000.0}
    failures = r.evaluate_dataset("solar_pv_installations", MANIFEST, bad)
    assert any("reject rate" in f for f in failures) and any("published total" in f for f in failures)


def test_capacity_rounding_is_tolerated():
    m = MANIFEST | {"published_monthly_total": 1234.567}
    assert r.evaluate_dataset("solar_pv_capacity", m, GOOD | {"cleansed_total": 1234.5671}) == []


@pytest.mark.parametrize("change, text", [({"null_keys": 1}, "NULL"), ({"duplicate_keys": 2}, "more than once"), ({"mart_installations": 1.0}, "dbt")])
def test_each_global_rule(change, text):
    failures = r.evaluate_global(GOOD_GLOBAL | change)
    assert len(failures) == 1 and text in failures[0]


def test_sql_inputs_are_validated():
    with pytest.raises(ValueError):
        r.dataset_queries("2026-10-25' OR '1'='1", "solar_pv_installations")
    with pytest.raises(ValueError):
        r.dataset_queries("2026-10-25", "x; DROP TABLE y")


class FakeCloudWatch:
    def __init__(self):
        self.values = []

    def put_metric_data(self, Namespace, MetricData):
        self.values.append((Namespace, MetricData[0]["Value"]))


def fake_query(counts, glob):
    def query(sql):
        if "solar_raw." in sql:
            return {"n": counts["raw_rows"]}
        if "installations_rejected" in sql:
            return {"n": counts["rejected_cells"]}
        if "sum(value), 0) AS total" in sql:
            return {"n": counts["cleansed_cells"], "total": counts["cleansed_total"]}
        for key, gsql in r.GLOBAL_QUERIES.items():
            if sql == gsql:
                return {"n": glob[key]}
        raise AssertionError(sql)
    return query


def test_run_publishes_zero_when_good():
    cw = FakeCloudWatch()
    report = r.run("2026-10-25", {"solar_pv_installations": MANIFEST}, query=fake_query(GOOD, GOOD_GLOBAL), cloudwatch=cw)
    assert report["passed"] and cw.values == [("SolarSuburbsLake", 0)]


def test_run_publishes_count_and_raises():
    cw = FakeCloudWatch()
    with pytest.raises(r.DataQualityError):
        r.run("2026-10-25", {"solar_pv_installations": MANIFEST},
              query=fake_query(GOOD | {"raw_rows": 1}, GOOD_GLOBAL | {"duplicate_keys": 3}), cloudwatch=cw)
    assert cw.values == [("SolarSuburbsLake", 2)]
