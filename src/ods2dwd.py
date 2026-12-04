import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import functions as F
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
)
from pyspark.sql.window import Window

from config.settings import (
    CATEGORY_TREE_FILE,
    DWD_EVENTS_DIR,
    EVENTS_FILE,
    ITEM_PROPERTIES_FILES,
    PROCESSED_DIR,
)
from src.utils import create_spark, ensure_parent


EVENT_SCHEMA = StructType([
    StructField("timestamp", LongType(), False),
    StructField("visitorid", LongType(), False),
    StructField("event", StringType(), False),
    StructField("itemid", LongType(), True),
    StructField("transactionid", StringType(), True),
])

CATEGORY_SCHEMA = StructType([
    StructField("categoryid", LongType(), False),
    StructField("parentid", LongType(), True),
])


def main() -> None:
    spark = create_spark("Retail Rocket ODS to DWD")
    ensure_parent(PROCESSED_DIR)

    events = (
        spark.read.schema(EVENT_SCHEMA)
        .option("header", "true")
        .csv(str(EVENTS_FILE))
        .where(
            F.col("visitorid").isNotNull()
            & (F.col("visitorid") > 0)
            & F.col("itemid").isNotNull()
            & F.col("event").isin("view", "addtocart", "transaction")
        )
        .withColumn(
            "event_time",
            F.to_timestamp(F.from_unixtime(F.col("timestamp") / 1000)),
        )
        .withColumn("event_date", F.to_date("event_time"))
        .dropDuplicates(["timestamp", "visitorid", "event", "itemid"])
    )

    category_tree = (
        spark.read.schema(CATEGORY_SCHEMA)
        .option("header", "true")
        .csv(str(CATEGORY_TREE_FILE))
    )

    property_frames = []
    for file_path in ITEM_PROPERTIES_FILES:
        frame = (
            spark.read.option("header", "true")
            .csv(str(file_path))
            .select(
                F.col("timestamp").cast(LongType()).alias("property_timestamp"),
                F.col("itemid").cast(LongType()).alias("itemid"),
                F.col("property"),
                F.col("value"),
            )
            .where((F.col("property") == "categoryid") & F.col("value").isNotNull())
            .withColumn("categoryid", F.col("value").cast(LongType()))
        )
        property_frames.append(frame)

    item_category = property_frames[0]
    for frame in property_frames[1:]:
        item_category = item_category.unionByName(frame)

    item_category = item_category.where(F.col("categoryid").isNotNull())
    item_category = (
        item_category
        .withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy("itemid")
                .orderBy(F.col("property_timestamp").desc())
            ),
        )
        .where(F.col("_rn") == 1)
        .select("itemid", "categoryid")
    )

    dwd_events = (
        events.join(item_category, "itemid", "left")
        .join(category_tree, "categoryid", "left")
        .select(
            "timestamp",
            "event_time",
            "event_date",
            "visitorid",
            "event",
            "itemid",
            "categoryid",
            "parentid",
            "transactionid",
        )
    )

    dwd_events.repartition(16).write.mode("overwrite").parquet(str(DWD_EVENTS_DIR))
    print(f"DWD events saved to {DWD_EVENTS_DIR}")
    spark.stop()


if __name__ == "__main__":
    main()
