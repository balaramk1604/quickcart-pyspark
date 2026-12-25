"""Missions 3 and 4 - integration and business metrics. (Owner: Member 3)"""
from pyspark.sql import Window
from pyspark.sql import functions as F


def payment_by_order(payments):
    """Bring payments to ONE row per order BEFORE joining (stops revenue inflation, T07)."""
    def total(status):
        return F.sum(F.when(F.col("payment_status") == status, F.col("payment_amount")).otherwise(0))

    agg = payments.groupBy("order_id").agg(
        F.count("*").alias("payment_count"),
        total("SUCCESS").alias("paid_amount"),
        total("REFUNDED").alias("refunded_amount"),
        F.max(F.struct("payment_date", "payment_id", "payment_status")).alias("latest"))
    return agg.select(
        "order_id", "payment_count", "paid_amount", "refunded_amount",
        F.when(F.col("refunded_amount") > 0, "REFUNDED")
        .when(F.col("paid_amount") > 0, "SUCCESS")
        .otherwise(F.col("latest.payment_status")).alias("payment_status"))


def delivery_by_order(deliveries):
    latest = Window.partitionBy("order_id").orderBy(F.col("dispatch_date").desc_nulls_last(),
                                                    F.col("delivery_id").desc())
    return (deliveries.withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1")
            .withColumn("delivery_days",
                        F.when((F.col("delivery_status") == "DELIVERED")
                               & (F.col("delivery_date") >= F.col("dispatch_date")),
                               F.datediff("delivery_date", "dispatch_date")))
            .select("order_id", "dispatch_date", "delivery_date", "delivery_status",
                    "courier_partner", "delivery_days"))


def build_fact(orders, customers, products, payments, deliveries):
    """Line-grain fact. LEFT joins keep every accepted line; unmatched rows are flagged.
    Payment amounts stay at order grain (order_summary) and are never copied onto lines."""
    cust = customers.select("customer_id", "customer_name", F.col("city").alias("customer_city"),
                            "customer_segment", F.lit(True).alias("customer_matched"))
    prod = products.select("product_id", "product_name", "category", "brand",
                           F.lit(True).alias("product_matched"))
    pay = payment_by_order(payments).select("order_id", "payment_status", "payment_count")
    dlv = delivery_by_order(deliveries)
    return (orders
            .join(F.broadcast(cust), "customer_id", "left")     # small masters: broadcast
            .join(F.broadcast(prod), "product_id", "left")
            .join(pay, "order_id", "left")                      # large-large: sort-merge
            .join(dlv, "order_id", "left")
            .fillna({"customer_matched": False, "product_matched": False, "category": "Unknown",
                     "payment_status": "MISSING", "delivery_status": "MISSING", "payment_count": 0}))


def order_summary(fact, payments):
    orders = fact.groupBy("order_id").agg(                       # exactly one row per order
        F.min("customer_id").alias("customer_id"), F.min("order_date").alias("order_date"),
        F.count("*").alias("line_count"), F.sum("net_sales").alias("net_sales"))
    return orders.join(payment_by_order(payments), "order_id", "left")


def sales_by(df, *cols):
    return (df.groupBy(*cols).agg(
        F.countDistinct("order_id").alias("orders"),
        F.sum("quantity").alias("units"),
        F.sum("gross_amount").alias("gross_amount"),
        F.sum("discount").alias("discount_amount"),
        F.sum("net_sales").alias("net_sales")).orderBy(*cols))


def customer_summary(fact):
    return (fact.groupBy("customer_id").agg(
        F.first("customer_name", ignorenulls=True).alias("customer_name"),
        F.first("customer_city", ignorenulls=True).alias("customer_city"),
        F.countDistinct("order_id").alias("order_count"),
        F.sum("net_sales").alias("total_spend"),
        F.max("order_date").alias("latest_order_date"))
        .withColumn("is_repeat_customer", F.col("order_count") > 1))


def payment_status_summary(fact):
    return (fact.groupBy("payment_status").agg(
        F.countDistinct("order_id").alias("orders"), F.sum("net_sales").alias("net_sales"))
        .orderBy("payment_status"))


def delivery_summary(fact):
    per_order = fact.select("order_id", "delivery_status", "courier_partner", "delivery_days").distinct()
    return (per_order.groupBy("delivery_status", "courier_partner").agg(
        F.count("*").alias("orders"),
        F.round(F.avg("delivery_days"), 2).alias("avg_days"),
        F.min("delivery_days").alias("min_days"),
        F.max("delivery_days").alias("max_days"))
        .orderBy("delivery_status", "courier_partner"))


def exceptions(fact, payments, deliveries):
    """Records kept for reconciliation instead of being silently dropped."""
    order_ids = fact.select("order_id").distinct()
    return {
        "orders_missing_payment": fact.filter("payment_status = 'MISSING'").select("order_id").distinct(),
        "orders_missing_delivery": fact.filter("delivery_status = 'MISSING'").select("order_id").distinct(),
        "unmatched_payments": payments.join(order_ids, "order_id", "left_anti"),
        "unmatched_deliveries": deliveries.join(order_ids, "order_id", "left_anti"),
        "unmatched_customer_lines": fact.filter(~F.col("customer_matched"))
        .select("order_id", "product_id", "customer_id", "net_sales"),
        "unmatched_product_lines": fact.filter(~F.col("product_matched"))
        .select("order_id", "product_id", "customer_id", "net_sales"),
    }
