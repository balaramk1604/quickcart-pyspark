"""Mission 5 - window functions. (Owner: Member 3)

partitionBy = the group inside which the calculation restarts.
orderBy     = the sequence inside that group (we always add a tie-breaker id so reruns agree).
"""
from pyspark.sql import Window
from pyspark.sql import functions as F


def top_products_by_category(fact, n=10):
    totals = fact.groupBy("category", "product_id", "product_name").agg(F.sum("net_sales").alias("net_sales"))
    w = Window.partitionBy("category").orderBy(F.col("net_sales").desc(), F.col("product_id"))
    return (totals.withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= n)
            .orderBy("category", "rank"))


def top_customers_by_city(summary, n=10):
    """City = the customer's home city from the master, so each customer is ranked once."""
    known = summary.filter(F.col("customer_city").isNotNull())
    w = Window.partitionBy("customer_city").orderBy(F.col("total_spend").desc(), F.col("customer_id"))
    return (known.withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= n)
            .orderBy("customer_city", "rank"))


def running_daily_revenue(fact):
    daily = fact.groupBy("order_date").agg(F.sum("net_sales").alias("net_sales"))
    # No partitionBy: one global sequence. Safe here because input is only one row per day.
    overall = Window.orderBy("order_date").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    month = (Window.partitionBy(F.date_format("order_date", "yyyy-MM")).orderBy("order_date")
             .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    return (daily.withColumn("running_revenue", F.sum("net_sales").over(overall))
            .withColumn("month_to_date", F.sum("net_sales").over(month))
            .orderBy("order_date"))


def latest_order_per_customer(fact):
    orders = fact.groupBy("customer_id", "order_id", "order_date").agg(F.sum("net_sales").alias("order_value"))
    w = Window.partitionBy("customer_id").orderBy(F.col("order_date").desc(), F.col("order_id").desc())
    return orders.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
