import sys
from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.append(str(Path(__file__).resolve().parents[1] / "src"))
from scd2_logic import build_timeline  # noqa: E402

COLUMNS = "enrollment_event_id int, member_id string, plan_tier string, effective_date date, updated_at timestamp"
JAN, MAR, JUN = date(2025, 1, 1), date(2025, 3, 1), date(2025, 6, 1)


@pytest.fixture(scope="module")
def spark():
    session = SparkSession.builder.master("local[1]").appName("tests").getOrCreate()
    yield session
    session.stop()


def timeline(spark, rows):
    result = build_timeline(spark.createDataFrame(rows, COLUMNS)).orderBy("effective_start")
    return [(r.plan_tier, r.effective_start, r.effective_end, r.is_current) for r in result.collect()]


def test_backdated_event_splits_history(spark):
    rows = [
        (1, "A", "GOLD", JAN, datetime(2025, 1, 1)),
        (2, "A", "SILVER", JUN, datetime(2025, 6, 1)),
        (3, "A", "BRONZE", MAR, datetime(2025, 7, 10)),  # arrives last, effective earlier
    ]
    assert timeline(spark, rows) == [
        ("GOLD", JAN, MAR, False),
        ("BRONZE", MAR, JUN, False),
        ("SILVER", JUN, None, True),
    ]


def test_latest_correction_wins_for_same_date(spark):
    rows = [
        (1, "A", "GOLD", JAN, datetime(2025, 1, 1)),
        (2, "A", "PLATINUM", JAN, datetime(2025, 2, 1)),
    ]
    assert timeline(spark, rows) == [("PLATINUM", JAN, None, True)]