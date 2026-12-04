import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import (
    ADS_FUNNEL_DIR,
    ANOMALY_DIR,
    ANOMALY_CSV,
    DAILY_FUNNEL_CSV,
    REPORT_DIR,
)
from src.utils import create_spark, ensure_parent


def main() -> None:
    spark = create_spark("Retail Rocket CSV Export")
    ensure_parent(REPORT_DIR)

    daily = spark.read.parquet(str(ADS_FUNNEL_DIR)).orderBy("date")
    daily.toPandas().to_csv(DAILY_FUNNEL_CSV, index=False, encoding="utf-8-sig")

    anomaly_path = ANOMALY_DIR
    anomaly = spark.read.parquet(str(anomaly_path)).orderBy("date")
    anomaly.toPandas().to_csv(ANOMALY_CSV, index=False, encoding="utf-8-sig")

    print(f"Funnel CSV saved to {DAILY_FUNNEL_CSV}")
    print(f"Anomaly CSV saved to {ANOMALY_CSV}")
    spark.stop()


if __name__ == "__main__":
    main()
