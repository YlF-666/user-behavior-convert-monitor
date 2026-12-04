import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession


def create_spark(app_name: str) -> SparkSession:
    python_executable = sys.executable
    os.environ["PYSPARK_PYTHON"] = python_executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_executable

    java_home = os.environ.get("JAVA_HOME")
    if java_home:
        os.environ["JAVA_HOME"] = java_home

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.session.timeZone", "UTC")
    )
    return builder.getOrCreate()


def ensure_parent(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
