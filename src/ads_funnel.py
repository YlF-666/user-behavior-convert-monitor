import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import functions as F

from config.settings import ADS_FUNNEL_DIR, DWS_SESSIONS_DIR, PROCESSED_DIR
from src.utils import create_spark, ensure_parent


def main() -> None:
    spark = create_spark("Retail Rocket ADS Funnel")
    ensure_parent(PROCESSED_DIR)

    sessions = spark.read.parquet(str(DWS_SESSIONS_DIR))
    sessions.createOrReplaceTempView("dws_sessions")

    funnel = spark.sql(
        """
        SELECT
            event_date AS date,
            COUNT(DISTINCT CASE WHEN event = 'view' THEN session_id END) AS view_sessions,
            COUNT(DISTINCT CASE WHEN event = 'addtocart' THEN session_id END) AS addtocart_sessions,
            COUNT(DISTINCT CASE WHEN event = 'transaction' THEN session_id END) AS transaction_sessions
        FROM dws_sessions
        GROUP BY event_date
        """
    ).withColumn(
        "view_to_add_rate",
        F.round(
            F.when(F.col("view_sessions") > 0,
                   F.col("addtocart_sessions") / F.col("view_sessions")
            ).otherwise(F.lit(None)),
            6,
        ),
    ).withColumn(
        "add_to_transaction_rate",
        F.round(
            F.when(F.col("addtocart_sessions") > 0,
                   F.col("transaction_sessions") / F.col("addtocart_sessions")
            ).otherwise(F.lit(None)),
            6,
        ),
    ).orderBy("date")

    funnel.repartition(1).write.mode("overwrite").parquet(str(ADS_FUNNEL_DIR))
    print(f"ADS funnel saved to {ADS_FUNNEL_DIR}")
    spark.stop()


if __name__ == "__main__":
    main()
