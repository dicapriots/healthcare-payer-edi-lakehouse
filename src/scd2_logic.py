"""SCD Type 2 timeline logic, shared by the Silver notebook and the tests."""
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window


def build_timeline(events: DataFrame) -> DataFrame:
    """Keep the latest update per (member_id, effective_date), then set each period's end date."""
    latest = Window.partitionBy("member_id", "effective_date").orderBy(
        F.col("updated_at").desc(), F.col("enrollment_event_id").desc()
    )
    timeline = Window.partitionBy("member_id").orderBy("effective_date")
    return (
        events.withColumn("rn", F.row_number().over(latest))
        .filter("rn = 1")
        .drop("rn")
        .withColumn("effective_end", F.lead("effective_date").over(timeline))
        .withColumn("is_current", F.col("effective_end").isNull())
        .withColumnRenamed("effective_date", "effective_start")
    )