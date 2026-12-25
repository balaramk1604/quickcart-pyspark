"""Mission 1 - distributed ingestion with explicit schemas. (Owner: Member 1)"""
import csv

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from .common import log

COLUMNS = {
    "orders": ["order_id", "order_date", "customer_id", "product_id", "quantity",
               "unit_price", "discount", "channel", "city"],
    "customers": ["customer_id", "customer_name", "email", "city", "customer_segment",
                  "registration_date"],
    "products": ["product_id", "product_name", "category", "brand", "list_price", "active_flag"],
    "payments": ["payment_id", "order_id", "payment_date", "payment_method",
                 "payment_amount", "payment_status"],
    "deliveries": ["delivery_id", "order_id", "dispatch_date", "delivery_date",
                   "delivery_status", "courier_partner"],
}


def raw_schema(name):
    """Bronze schema: everything is a string, so a bad value is preserved and can be
    quarantined with its original text. Typing happens explicitly in quality.py."""
    fields = [StructField(c, StringType(), True) for c in COLUMNS[name]]
    return StructType(fields + [StructField("_corrupt_record", StringType(), True)])


def read_dataset(spark, path, name):
    with open(path, newline="", encoding="utf-8") as f:
        header = next(csv.reader(f))
    if header != COLUMNS[name]:
        raise ValueError(f"{name}: header {header} does not match contract {COLUMNS[name]}")
    df = (spark.read.schema(raw_schema(name))
          .option("header", True)
          .option("mode", "PERMISSIVE")
          .option("columnNameOfCorruptRecord", "_corrupt_record")
          .option("escape", '"')
          .csv(str(path))
          .cache())      # required by Spark before querying only the corrupt-record column
    total = df.count()
    malformed = df.filter(F.col("_corrupt_record").isNotNull()).count()
    nulls = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in COLUMNS[name]]).first()
    log.info("%s: rows=%d malformed=%d nulls=%s", name, total, malformed, nulls.asDict())
    log.info("%s schema: %s", name, df.schema.simpleString())
    return df


def read_batch(spark, batch_dir):
    """Orders, payments and deliveries are expected; masters are optional in later batches."""
    frames = {}
    for name in COLUMNS:
        path = batch_dir / f"{name}.csv"
        if path.exists():
            frames[name] = read_dataset(spark, path, name)
        else:
            log.info("%s: no file in this batch", name)
    if not frames:
        raise FileNotFoundError(f"No CSV files in {batch_dir}")
    return frames
