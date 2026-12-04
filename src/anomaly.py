import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pandas as pd

from config.settings import ADS_FUNNEL_DIR, ANOMALY_DIR, ANOMALY_CSV, REPORT_DIR
from src.utils import create_spark, ensure_parent


def detect_3sigma(df: pd.DataFrame, column: str) -> pd.DataFrame:
    series = df[column].dropna()
    if len(series) == 0:
        df[f"{column}_is_anomaly"] = False
        df[f"{column}_lower"] = None
        df[f"{column}_upper"] = None
        return df

    mean = series.mean()
    std = series.std(ddof=0)
    lower = mean - 3 * std
    upper = mean + 3 * std
    df[f"{column}_lower"] = lower
    df[f"{column}_upper"] = upper
    df[f"{column}_is_anomaly"] = df[column].notna() & (
        (df[column] < lower) | (df[column] > upper)
    )
    return df


def main() -> None:
    spark = create_spark("Retail Rocket 3Sigma Anomaly")
    ensure_parent(ANOMALY_DIR)
    ensure_parent(REPORT_DIR)

    funnel = (
        spark.read.parquet(str(ADS_FUNNEL_DIR))
        .orderBy("date")
        .toPandas()
    )
    funnel["date"] = funnel["date"].astype(str)

    funnel = detect_3sigma(funnel, "view_to_add_rate")
    funnel = detect_3sigma(funnel, "add_to_transaction_rate")
    funnel["is_anomaly"] = (
        funnel["view_to_add_rate_is_anomaly"]
        | funnel["add_to_transaction_rate_is_anomaly"]
    )

    spark.createDataFrame(funnel).repartition(1).write.mode("overwrite").parquet(
        str(ANOMALY_DIR)
    )
    funnel.to_csv(ANOMALY_CSV, index=False, encoding="utf-8-sig")
    print(f"Anomaly result saved to {ANOMALY_CSV}")
    spark.stop()


if __name__ == "__main__":
    main()
