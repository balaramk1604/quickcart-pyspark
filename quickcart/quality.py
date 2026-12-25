"""Mission 2 - cleansing and quarantine. (Owner: Member 2)

Every cleaner returns (accepted, rejected). Rejected rows keep their original text and get a
`rejection_reason` (pipe separated). source rows = accepted rows + rejected rows, always.
Note: a null condition inside when() is silently "false", so every rule is written null-safe.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from .ingest import COLUMNS

MONEY = r"^-?\d{1,10}(\.\d{1,2})?$"


def key(c):
    return F.upper(F.trim(F.col(c)))


def money(c):
    v = F.trim(F.col(c))
    return F.when(v.rlike(MONEY), v.cast("decimal(12,2)"))


def date(c):
    v = F.trim(F.col(c))
    return F.when(v.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(v, "yyyy-MM-dd"))


def blank(c):
    return F.col(c).isNull() | (F.trim(F.col(c)) == "")


def bad_key(c, prefix):
    return ~F.coalesce(key(c).rlike(f"^{prefix}\\d+$"), F.lit(False))


def flag(condition, label):
    return F.when(condition, F.lit(label))      # concat_ws ignores the nulls


def _with_reasons(raw, name, flags):
    """Attach rule failures plus EXACT_DUPLICATE (2nd and later identical copies)."""
    same = Window.partitionBy(*COLUMNS[name], "_corrupt_record").orderBy(F.lit(1))
    flags = flags + [flag(F.col("_copy") > 1, "EXACT_DUPLICATE")]
    return (raw.withColumn("_copy", F.row_number().over(same))
            .withColumn("rejection_reason",
                        F.when(F.col("_corrupt_record").isNotNull(), F.lit("MALFORMED_RECORD"))
                        .otherwise(F.concat_ws("|", *flags))))


def _flag_conflicts(df, keys):
    """Same business key, different content: we cannot know which is right, so quarantine all."""
    group = Window.partitionBy(*[f"_k_{k}" for k in keys])
    ok = F.col("rejection_reason") == ""
    for k in keys:
        df = df.withColumn(f"_k_{k}", key(k))
    df = df.withColumn("_n", F.sum(F.when(ok, 1).otherwise(0)).over(group))
    return df.withColumn("rejection_reason",
                         F.when(ok & (F.col("_n") > 1), F.lit("CONFLICTING_DUPLICATE_KEY"))
                         .otherwise(F.col("rejection_reason")))


def _split(df, name, typed_columns):
    accepted = df.filter(F.col("rejection_reason") == "").select(*typed_columns)
    rejected = (df.filter(F.col("rejection_reason") != "")
                .select(*COLUMNS[name], "_corrupt_record", "rejection_reason"))
    return accepted, rejected


def clean_orders(raw):
    qty = F.when(F.trim("quantity").rlike(r"^\d{1,6}$"), F.trim("quantity").cast("int"))
    price, disc, day = money("unit_price"), money("discount"), date("order_date")
    channel = F.regexp_replace(key("channel"), r"[ \-]+", "_")
    channel = (F.when(channel.isin("WEB", "WEBSITE"), "WEB")
               .when(channel.isin("MOBILE_APP", "APP", "MOBILE"), "MOBILE_APP"))
    df = _with_reasons(raw, "orders", [
        flag(bad_key("order_id", "O"), "INVALID_ORDER_ID"),
        flag(bad_key("customer_id", "C"), "INVALID_CUSTOMER_ID"),
        flag(bad_key("product_id", "P"), "INVALID_PRODUCT_ID"),
        flag(day.isNull(), "INVALID_ORDER_DATE"),
        flag(qty.isNull() | (qty <= 0), "INVALID_QUANTITY"),
        flag(price.isNull() | (price <= 0), "INVALID_UNIT_PRICE"),
        flag(disc.isNull() | (disc < 0) | (disc > qty * price), "INVALID_DISCOUNT"),
        flag(channel.isNull(), "UNEXPECTED_CHANNEL"),
    ])
    df = _flag_conflicts(df, ["order_id", "product_id"])
    gross = (qty * price).cast("decimal(14,2)")
    return _split(df, "orders", [
        key("order_id").alias("order_id"), key("product_id").alias("product_id"),
        day.alias("order_date"), F.date_format(day, "yyyy-MM").alias("order_month"),
        key("customer_id").alias("customer_id"), qty.alias("quantity"),
        price.alias("unit_price"), disc.alias("discount"), channel.alias("channel"),
        F.when(blank("city"), "Unknown").otherwise(F.initcap(F.trim("city"))).alias("city"),
        gross.alias("gross_amount"), (gross - disc).cast("decimal(14,2)").alias("net_sales"),
    ])


def clean_customers(raw):
    """Master duplicates: keep the latest registration per customer_id (prevents join fan-out)."""
    df = _with_reasons(raw, "customers", [flag(bad_key("customer_id", "C"), "INVALID_CUSTOMER_ID")])
    latest = (Window.partitionBy(key("customer_id"), F.col("rejection_reason") == "")
              .orderBy(date("registration_date").desc_nulls_last(), F.col("email").desc_nulls_last(),
                       F.col("city"), F.col("customer_segment")))
    df = (df.withColumn("_rn", F.row_number().over(latest))
          .withColumn("rejection_reason",
                      F.when((F.col("rejection_reason") == "") & (F.col("_rn") > 1),
                             "DUPLICATE_CUSTOMER_KEY").otherwise(F.col("rejection_reason"))))
    return _split(df, "customers", [
        key("customer_id").alias("customer_id"), F.trim("customer_name").alias("customer_name"),
        F.lower(F.trim("email")).alias("email"), F.initcap(F.trim("city")).alias("city"),
        F.initcap(F.trim("customer_segment")).alias("customer_segment"),
        date("registration_date").alias("registration_date"),
        F.concat_ws("|", flag(blank("email"), "MISSING_EMAIL"),
                    flag(date("registration_date").isNull(), "INVALID_REGISTRATION_DATE")
                    ).alias("quality_issue"),
    ])


def clean_products(raw):
    df = _with_reasons(raw, "products", [flag(bad_key("product_id", "P"), "INVALID_PRODUCT_ID")])
    df = _flag_conflicts(df, ["product_id"])
    price = money("list_price")
    return _split(df, "products", [
        key("product_id").alias("product_id"), F.trim("product_name").alias("product_name"),
        F.when(blank("category"), "Unknown").otherwise(F.initcap(F.trim("category"))).alias("category"),
        F.trim("brand").alias("brand"), price.alias("list_price"),
        key("active_flag").alias("active_flag"),
        F.concat_ws("|", flag(price.isNull() | (price <= 0), "INVALID_LIST_PRICE")).alias("quality_issue"),
    ])


def clean_payments(raw):
    amount, day, status = money("payment_amount"), date("payment_date"), key("payment_status")
    df = _with_reasons(raw, "payments", [
        flag(bad_key("payment_id", "PAY"), "INVALID_PAYMENT_ID"),
        flag(bad_key("order_id", "O"), "INVALID_ORDER_ID"),
        flag(amount.isNull() | (amount < 0), "INVALID_PAYMENT_AMOUNT"),
        flag(day.isNull(), "INVALID_PAYMENT_DATE"),
        flag(~F.coalesce(status.isin("SUCCESS", "FAILED", "PENDING", "REFUNDED"), F.lit(False)),
             "UNEXPECTED_PAYMENT_STATUS"),
    ])
    df = _flag_conflicts(df, ["payment_id"])
    return _split(df, "payments", [
        key("payment_id").alias("payment_id"), key("order_id").alias("order_id"),
        day.alias("payment_date"), key("payment_method").alias("payment_method"),
        amount.alias("payment_amount"), status.alias("payment_status"),
    ])


def clean_deliveries(raw):
    dispatch, delivered, status = date("dispatch_date"), date("delivery_date"), key("delivery_status")
    df = _with_reasons(raw, "deliveries", [
        flag(bad_key("delivery_id", "D"), "INVALID_DELIVERY_ID"),
        flag(bad_key("order_id", "O"), "INVALID_ORDER_ID"),
        flag(~blank("dispatch_date") & dispatch.isNull(), "MALFORMED_DISPATCH_DATE"),
        flag(~blank("delivery_date") & delivered.isNull(), "MALFORMED_DELIVERY_DATE"),
        flag(~F.coalesce(status.isin("DELIVERED", "IN_TRANSIT", "PENDING", "RETURNED", "CANCELLED"),
                         F.lit(False)), "UNEXPECTED_DELIVERY_STATUS"),
    ])
    df = _flag_conflicts(df, ["delivery_id"])
    return _split(df, "deliveries", [
        key("delivery_id").alias("delivery_id"), key("order_id").alias("order_id"),
        dispatch.alias("dispatch_date"), delivered.alias("delivery_date"),
        status.alias("delivery_status"), F.trim("courier_partner").alias("courier_partner"),
    ])


CLEANERS = {"orders": clean_orders, "customers": clean_customers, "products": clean_products,
            "payments": clean_payments, "deliveries": clean_deliveries}


def issue_counts(rejected, dataset):
    return (rejected.select(F.explode(F.split("rejection_reason", r"\|")).alias("issue"))
            .groupBy("issue").count()
            .select(F.lit(dataset).alias("dataset"), "issue", F.col("count").alias("rows")))
