"""Configuration, Spark session, logging and small file helpers. (Owner: Member 1)"""
import csv
import json
import logging
import shutil
import sys
from pathlib import Path

from pyspark.sql import SparkSession

log = logging.getLogger("quickcart")


def load_config(path="config.json"):
    path = Path(path).resolve()
    cfg = json.loads(path.read_text())
    for key in ("input_dir", "output_dir", "log_dir"):
        cfg[key] = (path.parent / cfg[key]).resolve()      # relative to the config file
    return cfg


def setup_logging(cfg, name):
    cfg["log_dir"].mkdir(parents=True, exist_ok=True)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    log.setLevel(logging.INFO)
    log.handlers.clear()
    for handler in (logging.StreamHandler(sys.stdout),
                    logging.FileHandler(cfg["log_dir"] / f"{name}.log")):
        handler.setFormatter(fmt)
        log.addHandler(handler)


def get_spark(cfg):
    spark = (SparkSession.builder.appName("QuickCartPipeline")
             .master(cfg["master"])
             .config("spark.driver.memory", cfg["driver_memory"])
             .config("spark.sql.shuffle.partitions", cfg["shuffle_partitions"])
             .config("spark.sql.adaptive.enabled", "true")
             # Bad values must become NULL so that we can quarantine them, not crash the job
             .config("spark.sql.ansi.enabled", "false")
             .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
             # Keep order_month ("2026-01") a string when reading partitions back
             .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def save_csv(df, path):
    """Write a SMALL report as one readable CSV file. Never use for large data."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(df.columns)
        writer.writerows([list(r) for r in df.collect()])


def swap_dir(spark, staging, target):
    """Replace target with a fully written staging folder (local filesystem)."""
    target, staging = Path(target), Path(staging)
    old = target.with_name(target.name + "__old")
    shutil.rmtree(old, ignore_errors=True)
    if target.exists():
        target.rename(old)
    staging.rename(target)
    shutil.rmtree(old, ignore_errors=True)
    spark.catalog.refreshByPath(str(target))
