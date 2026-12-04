import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from config.settings import (
    DWD_EVENTS_DIR,
    DWS_SESSIONS_DIR,
    PROCESSED_DIR,
    SESSION_TIMEOUT_SECONDS,
)
from src.utils import create_spark, ensure_parent


def main() -> None:
    spark = create_spark("Retail Rocket DWS Sessions")
    ensure_parent(PROCESSED_DIR)

    events = spark.read.parquet(str(DWD_EVENTS_DIR))
    visitor_window = Window.partitionBy("visitorid").orderBy("event_time")

    ordered = events.withColumn(
        "_previous_event_time",
        F.lag("event_time").over(visitor_window),
    )
    marked = ordered.withColumn(
        "_is_new_session",
        F.when(
            F.col("_previous_event_time").isNull()
            | (
                F.unix_timestamp("event_time")
                - F.unix_timestamp("_previous_event_time")
                > SESSION_TIMEOUT_SECONDS
            ),
            F.lit(1),
        ).otherwise(F.lit(0)),
    )

    cumulative_window = visitor_window.rowsBetween(
        Window.unboundedPreceding,
        Window.currentRow,
    )
    sessions = (
        marked.withColumn("_session_seq", F.sum("_is_new_session").over(cumulative_window))
        .withColumn(
            "session_id",
            F.concat_ws(
                "_",
                F.col("visitorid").cast("string"),
                F.col("_session_seq").cast("string"),
            ),
        )
        .select(
            "session_id",
            "visitorid",
            "_session_seq",
            "event_time",
            "event_date",
            "event",
            "itemid",
            "categoryid",
            "parentid",
            "transactionid",
        )
    )

    sessions.repartition(16).write.mode("overwrite").parquet(
        str(DWS_SESSIONS_DIR)
    )
    print(f"DWS sessions saved to {DWS_SESSIONS_DIR}")
    spark.stop()


if __name__ == "__main__":
    main()
