"""Simulate a source system: generate nested JSON order events for one day.

- New orders: randomly sample existing delivered orders, replace their IDs,
  and shift their dates to batch_date.
  Some customers (pct_move) will "move to a new address" to test SCD Type 2.
- Updates: orders that have not yet been delivered are changed to delivered.
"""
import hashlib

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

ORDER_COLS = ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
              "order_approved_at", "order_delivered_carrier_date",
              "order_delivered_customer_date", "order_estimated_delivery_date"]
CUSTOMER_COLS = ["customer_id", "customer_unique_id", "customer_zip_code_prefix",
                 "customer_city", "customer_state"]
ADDRESS_COLS = ["customer_zip_code_prefix", "customer_city", "customer_state"]
ITEM_COLS = ["order_id", "order_item_id", "product_id", "seller_id",
             "shipping_limit_date", "price", "freight_value"]
PAYMENT_COLS = ["order_id", "payment_sequential", "payment_type",
                "payment_installments", "payment_value"]
OPEN_STATUSES = ["created", "approved", "processing", "invoiced", "shipped"]


def _fmt(df: DataFrame, cols: list[str]) -> list:
    """Convert timestamps to 'yyyy-MM-dd HH:mm:ss' strings to match the source system format."""
    types = dict(df.dtypes)
    return [F.date_format(c, "yyyy-MM-dd HH:mm:ss").alias(c) if types[c] == "timestamp" else F.col(c)
            for c in cols]


def _package(orders, customers, items, payments, event_type: str) -> DataFrame:
    """Combine four DataFrames into one event per order (struct + array)."""
    items_arr = items.groupBy("order_id").agg(
        F.collect_list(F.struct(*_fmt(items, ITEM_COLS))).alias("items"))
    pays_arr = payments.groupBy("order_id").agg(
        F.collect_list(F.struct(*PAYMENT_COLS)).alias("payments"))
    cust = customers.select(F.col("customer_id").alias("_cid"),
                            F.struct(*CUSTOMER_COLS).alias("customer"))
    return (
        orders.join(cust, orders.customer_id == cust._cid, "left")
              .join(items_arr, "order_id", "left")
              .join(pays_arr, "order_id", "left")
              .select(
                  F.lit(event_type).alias("event_type"),
                  F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss").alias("event_ts"),
                  F.struct(*_fmt(orders, ORDER_COLS)).alias("order"),
                  "customer", "items", "payments")
    )


def make_feed(spark: SparkSession, catalog: str, batch_date: str, out_path: str,
              n_new: int = 300, n_updates: int = 100, pct_move: float = 0.1,
              seed: int | None = None) -> tuple[str, int]:
    # Generate the seed from batch_date so rerunning the same date produces the same sample (deterministic).
    if seed is None:
        seed = int(hashlib.md5(batch_date.encode()).hexdigest()[:8], 16)

    s = f"{catalog}.olist_silver"
    orders = spark.table(f"{s}.orders")
    customers = spark.table(f"{s}.customers")
    items = spark.table(f"{s}.order_items")
    pays = spark.table(f"{s}.order_payments")
    batch_day = F.to_date(F.lit(batch_date))

    # ---------- 1) New orders ----------
    sampled = (orders.where("order_status = 'delivered'")
                     .orderBy(F.rand(seed)).limit(n_new)
                     .select("order_id", "customer_id", "order_purchase_timestamp",
                             "order_estimated_delivery_date"))
    new_orders = (
        sampled
        .withColumn("src_order_id", F.col("order_id"))
        .withColumn("src_customer_id", F.col("customer_id"))
        .withColumn("order_id", F.md5(F.concat_ws("|", "src_order_id", F.lit(batch_date))))
        .withColumn("customer_id", F.md5(F.concat_ws("|", "order_id", F.lit("customer"))))
        .withColumn("shift", F.datediff(batch_day, F.to_date("order_purchase_timestamp")))
        .withColumn("order_purchase_timestamp", F.expr("timestampadd(DAY, shift, order_purchase_timestamp)"))
        .withColumn("order_approved_at", F.expr("timestampadd(MINUTE, 30, order_purchase_timestamp)"))
        .withColumn("order_estimated_delivery_date",
                    F.expr("timestampadd(DAY, shift, order_estimated_delivery_date)"))
        .withColumn("order_status", F.lit("approved"))
        .withColumn("order_delivered_carrier_date", F.lit(None).cast("timestamp"))
        .withColumn("order_delivered_customer_date", F.lit(None).cast("timestamp"))
    )

    # Customers for new orders: retain the original customer_unique_id but assign a new customer_id,
    # simulating the actual Olist data model.
    new_addr = (customers.select(*ADDRESS_COLS).orderBy(F.rand(seed + 1)).limit(n_new)
                         .withColumn("_k", F.row_number().over(Window.orderBy(F.lit(1)))))
    src_cust = customers.select(F.col("customer_id").alias("src_customer_id"),
                                "customer_unique_id", *ADDRESS_COLS)
    new_customers = (
        new_orders.select("customer_id", "src_customer_id")
        .join(src_cust, "src_customer_id")
        .withColumn("_k", F.row_number().over(Window.orderBy("customer_id")))
        .withColumn("_move", F.rand(seed + 2) < pct_move)          # Approximately 10% move to a new address
        .join(new_addr.select("_k", *[F.col(c).alias(f"new_{c}") for c in ADDRESS_COLS]), "_k", "left")
        .select("customer_id", "customer_unique_id",
                *[F.when(F.col("_move"), F.col(f"new_{c}")).otherwise(F.col(c)).alias(c)
                  for c in ADDRESS_COLS])
    )

    id_map = new_orders.select("order_id", "src_order_id", "shift")
    new_items = (items.withColumnRenamed("order_id", "src_order_id").join(id_map, "src_order_id")
                      .withColumn("shipping_limit_date",
                                  F.expr("timestampadd(DAY, shift, shipping_limit_date)"))
                      .select(*ITEM_COLS))
    new_pays = (pays.withColumnRenamed("order_id", "src_order_id").join(id_map, "src_order_id")
                    .select(*PAYMENT_COLS))
    new_orders = new_orders.select(*ORDER_COLS)

    # ---------- 2) Updates: pending orders -> delivered ----------
    upd = (orders.where(F.col("order_status").isin(OPEN_STATUSES)
                        & (F.to_date("order_purchase_timestamp") < batch_day))
                 .orderBy(F.rand(seed + 3)).limit(n_updates)
                 .withColumn("order_status", F.lit("delivered"))
                 .withColumn("order_delivered_carrier_date",
                             F.coalesce("order_delivered_carrier_date",
                                        F.expr(f"to_timestamp('{batch_date} 09:00:00')")))
                 .withColumn("order_delivered_customer_date",
                             F.expr(f"to_timestamp('{batch_date} 15:00:00')"))
                 .select(*ORDER_COLS))
    upd_ids = upd.select("order_id")
    upd_customers = customers.join(upd.select("customer_id"), "customer_id").select(*CUSTOMER_COLS)
    upd_items = items.join(upd_ids, "order_id").select(*ITEM_COLS)
    upd_pays = pays.join(upd_ids, "order_id").select(*PAYMENT_COLS)

    events = (_package(new_orders, new_customers, new_items, new_pays, "order_created")
              .unionByName(_package(upd, upd_customers, upd_items, upd_pays, "order_updated")))

    out = f"{out_path}/batch_{batch_date}"
    events.coalesce(1).write.mode("overwrite").json(out)
    return out, spark.read.json(out).count()