"""Minimum validation checks written in Spark SQL. (Owner: Member 3)"""
from .common import log, save_csv

QUERIES = {
    "01_row_counts": """
        SELECT 'source_order_rows_this_batch' AS metric, COUNT(*) AS value FROM raw_orders
        UNION ALL SELECT 'rejected_order_rows_this_batch', COUNT(*) FROM rejected_orders
        UNION ALL SELECT 'accepted_lines_all_batches', COUNT(*) FROM orders
        UNION ALL SELECT 'final_fact_rows', COUNT(*) FROM fact""",
    "02_duplicate_order_lines": """
        SELECT upper(trim(order_id)) AS order_id, upper(trim(product_id)) AS product_id, COUNT(*) AS copies
        FROM raw_orders WHERE order_id IS NOT NULL AND product_id IS NOT NULL
        GROUP BY 1, 2 HAVING COUNT(*) > 1 ORDER BY copies DESC, 1, 2""",
    "03_ids_absent_from_master": """
        SELECT 'customer' AS missing_master, o.order_id, o.customer_id AS missing_id
        FROM orders o LEFT ANTI JOIN customers c ON o.customer_id = c.customer_id
        UNION ALL
        SELECT 'product', o.order_id, o.product_id
        FROM orders o LEFT ANTI JOIN products p ON o.product_id = p.product_id""",
    "04_net_sales_before_after": """
        SELECT a.total AS before_integration, b.total AS after_integration, b.total - a.total AS difference
        FROM (SELECT SUM(net_sales) AS total FROM orders) a
        CROSS JOIN (SELECT SUM(net_sales) AS total FROM fact) b""",
    "05_orders_with_multiple_payments": """
        SELECT order_id, COUNT(*) AS records, concat_ws(',', sort_array(collect_list(payment_status))) AS statuses,
               SUM(CASE WHEN payment_status = 'SUCCESS' THEN payment_amount ELSE 0 END) AS successful_amount
        FROM payments GROUP BY order_id HAVING COUNT(*) > 1 ORDER BY order_id""",
    "06_missing_payment_or_delivery": """
        SELECT order_id, payment_status, delivery_status FROM fact
        WHERE payment_status = 'MISSING' OR delivery_status = 'MISSING'
        GROUP BY order_id, payment_status, delivery_status ORDER BY order_id""",
    "07_top_product_mismatches": """
        WITH t AS (SELECT category, product_id, SUM(net_sales) AS total FROM fact GROUP BY category, product_id),
             best AS (SELECT category, MAX(total) AS total FROM t GROUP BY category)
        SELECT w.* FROM top_products w JOIN best b ON w.category = b.category
        WHERE w.rank = 1 AND w.net_sales <> b.total""",
    "08_top_customer_mismatches": """
        WITH t AS (SELECT customer_city, customer_id, SUM(net_sales) AS total FROM fact
                   WHERE customer_city IS NOT NULL GROUP BY customer_city, customer_id),
             best AS (SELECT customer_city, MAX(total) AS total FROM t GROUP BY customer_city)
        SELECT w.* FROM top_customers w JOIN best b ON w.customer_city = b.customer_city
        WHERE w.rank = 1 AND w.total_spend <> b.total""",
}


def run_sql_checks(spark, views, report_dir):
    for name, df in views.items():
        df.createOrReplaceTempView(name)
    results = {}
    for name, query in QUERIES.items():
        results[name] = spark.sql(query)
        save_csv(results[name], report_dir / "sql" / f"{name}.csv")
        log.info("SQL check %s done", name)
    return results
