"""Extension A6 - cross-record data-quality rules. (Owner: Member 2)

Output: quality issue table (rule_id, record_key, severity, reason).
DQ01/DQ02 look at the RAW payments of the current batch; the rest look at the merged data.
"""
from pyspark.sql import functions as F


def _issue(df, rule_id, key_col, severity, reason):
    return df.select(F.lit(rule_id).alias("rule_id"), F.col(key_col).cast("string").alias("record_key"),
                     F.lit(severity).alias("severity"), F.lit(reason).alias("reason"))


def run_rules(raw_payments, fact, orders_summary, threshold):
    reference = raw_payments.filter(F.col("payment_id").isNotNull()).groupBy("payment_id").count()
    per_order = fact.select("order_id", "payment_status", "delivery_status",
                            "dispatch_date", "delivery_date").distinct()
    checks = [
        _issue(reference.filter("count > 1"), "DQ01", "payment_id", "HIGH",
               "Duplicate payment reference"),
        _issue(raw_payments.filter("upper(trim(payment_status)) = 'SUCCESS'").dropDuplicates()
               .groupBy("order_id").count().filter("count > 1"),
               "DQ02", "order_id", "HIGH", "More than one successful payment for an order"),
        _issue(per_order.filter("delivery_status = 'DELIVERED' AND payment_status IN ('FAILED','PENDING','MISSING')"),
               "DQ03", "order_id", "HIGH", "Conflicting status: delivered but not paid"),
        _issue(orders_summary.filter(F.col("net_sales") > threshold),
               "DQ04", "order_id", "MEDIUM", f"Unusually high order value (> {threshold})"),
        _issue(per_order.filter("delivery_date < dispatch_date"),
               "DQ05", "order_id", "HIGH", "Delivery date earlier than dispatch date"),
        _issue(per_order.filter("delivery_status = 'DELIVERED' AND delivery_date IS NULL"),
               "DQ06", "order_id", "MEDIUM", "Delivered without a delivery date"),
        _issue(orders_summary.filter("payment_status = 'SUCCESS' AND abs(paid_amount - net_sales) > 1"),
               "DQ07", "order_id", "MEDIUM", "Paid amount differs from accepted order value"),
    ]
    result = checks[0]
    for df in checks[1:]:
        result = result.unionByName(df)
    return result
