from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import *

META_COLS = ["_ingested_at"]

# ---------- helpers ----------

def _ts(c: str):
    return expr(f"try_to_timestamp(CAST('{c}' AS STRING))").alias(c)

def _int(c: str, alias: str | None = None):
    return expr(f"try_cast(try_cast('{c}' AS DOUBLE) AS INT)").alias(alias or c)

def _dec(c: str):
    return expr(f"try_cast('{c}' AS DECIMAL(12,2))").alias(c)

def _dbl(c: str):
    return expr(f"try_cast('{c}' AS DOUBLE)").alias(c)

def _str(c: str):
    return trim(col(c).cast("string")).alias(c)

def _zip(c: str, alias: str | None = None):
    return lpad(trim(col(c).cast("string")), 5, "0").alias(alias or c)

def _meta(df: DataFrame) -> list:
    return [col(c) for c in META_COLS if c in df.columns]

def _finish(df: DataFrame) -> DataFrame:
    return df.withColumn("_updated_at", current_timestamp())

# ---------- orders ----------
ORDER_TS_COLS = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
]

def transform_orders(df: DataFrame) -> DataFrame:
    out = df.select(
        _str("order_id"),
        _str("customer_id"),
        lower(trim(col("order_status"))).alias("order_status"),
        *[_ts(c) for c in ORDER_TS_COLS],
        *_meta(df),
    )
    out = (
        out
        .withColumn("delivery_days",
                    datediff("order_delivered_customer_date", "order_purchase_timestamp"))
        .withColumn("is_late",
                    when(F.col("order_delivered_customer_date").isNull(), lit(None).cast("boolean"))
                     .otherwise(to_date("order_delivered_customer_date")
                                > to_date("order_estimated_delivery_date")))
        .where(F.col("order_id").isNotNull())
        .dropDuplicates(["order_id"])
    )
    return _finish(out)


# ---------- customers / sellers ----------
def transform_customers(df: DataFrame) -> DataFrame:
    out = df.select(
        _str("customer_id"),
        _str("customer_unique_id"),
        _zip("customer_zip_code_prefix"),
        lower(trim("customer_city")).alias("customer_city"),
        upper(trim("customer_state")).alias("customer_state"),
        *_meta(df),
    )
    return _finish(out.where("customer_id IS NOT NULL").dropDuplicates(["customer_id"]))


def transform_sellers(df: DataFrame) -> DataFrame:
    out = df.select(
        _str("seller_id"),
        _zip("seller_zip_code_prefix"),
        lower(trim("seller_city")).alias("seller_city"),
        upper(trim("seller_state")).alias("seller_state"),
        *_meta(df),
    )
    return _finish(out.where("seller_id IS NOT NULL").dropDuplicates(["seller_id"]))


# ---------- products ----------
def transform_products(products: DataFrame, translation: DataFrame) -> DataFrame:
    t = translation.select(
        trim("product_category_name").alias("product_category_name"),
        trim("product_category_name_english").alias("_category_en"),
    )
    p = products.select(
        _str("product_id"),
        trim("product_category_name").alias("product_category_name"),
        _int("product_name_lenght", "product_name_length"),
        _int("product_description_lenght", "product_description_length"),
        _int("product_photos_qty"),
        _int("product_weight_g"),
        _int("product_length_cm"),
        _int("product_height_cm"),
        _int("product_width_cm"),
        *_meta(products),
    )
    out = (
        p.join(broadcast(t), "product_category_name", "left")
         .withColumn("product_category",
                     coalesce("_category_en", "product_category_name", lit("unknown")))
         .drop("_category_en")
    )
    return _finish(out.where("product_id IS NOT NULL").dropDuplicates(["product_id"]))


# ---------- order items / payments ----------
def transform_order_items(df: DataFrame) -> DataFrame:
    out = df.select(
        _str("order_id"),
        _int("order_item_id"),
        _str("product_id"),
        _str("seller_id"),
        _ts("shipping_limit_date"),
        _dec("price"),
        _dec("freight_value"),
        *_meta(df),
    )
    out = out.where("order_id IS NOT NULL AND order_item_id IS NOT NULL")
    return _finish(out.dropDuplicates(["order_id", "order_item_id"]))


def transform_payments(df: DataFrame) -> DataFrame:
    out = df.select(
        _str("order_id"),
        _int("payment_sequential"),
        lower(trim("payment_type")).alias("payment_type"),
        _int("payment_installments"),
        _dec("payment_value"),
        *_meta(df),
    )
    out = out.where("order_id IS NOT NULL AND payment_sequential IS NOT NULL")
    return _finish(out.dropDuplicates(["order_id", "payment_sequential"]))


# ---------- reviews ----------
def transform_reviews(df: DataFrame) -> DataFrame:
    out = df.select(
        _str("review_id"),
        _str("order_id"),
        _int("review_score"),
        _str("review_comment_title"),
        _str("review_comment_message"),
        _ts("review_creation_date"),
        _ts("review_answer_timestamp"),
        *_meta(df),
    )
    out = out.where(col("review_score").between(1, 5) & col("order_id").isNotNull())
    w = (Window.partitionBy("order_id")
               .orderBy(col("review_answer_timestamp").desc_nulls_last(), col("review_id")))
    out = out.withColumn("_rn", row_number().over(w)).where("_rn = 1").drop("_rn")
    return _finish(out)


# ---------- geolocation ----------
def transform_geolocation(df: DataFrame) -> DataFrame:
    out = (
        df.select(
            _zip("geolocation_zip_code_prefix", "zip_code_prefix"),
            _dbl("geolocation_lat"),
            _dbl("geolocation_lng"),
            lower(trim("geolocation_city")).alias("city"),
            upper(trim("geolocation_state")).alias("state"),
        )
        .where("geolocation_lat BETWEEN -35 AND 6 AND geolocation_lng BETWEEN -75 AND -30")
        .groupBy("zip_code_prefix")
        .agg(
            avg("geolocation_lat").alias("lat"),
            avg("geolocation_lng").alias("lng"),
            first("city", ignorenulls=True).alias("city"),
            first("state", ignorenulls=True).alias("state"),
        )
    )
    return _finish(out)