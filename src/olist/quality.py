
"""Simple Data Quality Checks

Each check is a SQL query that returns a single value:
the number of rows that are considered "invalid".

A check passes when bad_rows <= threshold.
"""
from dataclasses import dataclass, asdict

from pyspark.sql import SparkSession

VALID_ORDER_STATUSES = ("created", "approved", "processing", "invoiced",
                        "shipped", "delivered", "canceled", "unavailable")


@dataclass
class Check:
    name: str
    severity: str          # "error" | "warn"
    sql: str
    threshold: int = 0


def default_checks(catalog: str) -> list[Check]:
    s = f"{catalog}.olist_silver"
    g = f"{catalog}.olist_gold"
    statuses = ", ".join(f"'{x}'" for x in VALID_ORDER_STATUSES)
    return [
        # --- uniqueness ---
        Check("silver_orders_pk_unique", "error",
              f"SELECT COUNT(*) FROM (SELECT order_id FROM {s}.orders GROUP BY 1 HAVING COUNT(*) > 1)"),
        Check("fact_sales_pk_unique", "error",
              f"SELECT COUNT(*) - COUNT(DISTINCT order_id, order_item_id) FROM {g}.fact_sales"),
        Check("dim_customer_one_current", "error",
              f"""SELECT COUNT(*) FROM (SELECT customer_unique_id FROM {g}.dim_customer
                  WHERE is_current GROUP BY 1 HAVING COUNT(*) <> 1)"""),

        # --- completeness ---
        Check("silver_orders_purchase_ts_not_null", "error",
              f"SELECT COUNT(*) FROM {s}.orders WHERE order_purchase_timestamp IS NULL"),
        Check("fact_sales_customer_sk_not_null", "error",
              f"SELECT COUNT(*) FROM {g}.fact_sales WHERE customer_sk IS NULL"),

        # --- validity ---
        Check("silver_orders_status_valid", "error",
              f"SELECT COUNT(*) FROM {s}.orders WHERE order_status NOT IN ({statuses})"),
        Check("silver_items_price_non_negative", "error",
              f"SELECT COUNT(*) FROM {s}.order_items WHERE price < 0 OR freight_value < 0"),
        Check("silver_reviews_score_range", "error",
              f"SELECT COUNT(*) FROM {s}.order_reviews WHERE review_score NOT BETWEEN 1 AND 5"),

        # --- referential integrity ---
        Check("silver_items_have_order", "error",
              f"SELECT COUNT(*) FROM {s}.order_items i LEFT ANTI JOIN {s}.orders o ON i.order_id = o.order_id"),
        Check("silver_items_have_product", "warn",
              f"SELECT COUNT(*) FROM {s}.order_items i LEFT ANTI JOIN {s}.products p ON i.product_id = p.product_id"),

        # --- known data issues (warn) ---
        Check("delivered_without_date", "warn",
              f"""SELECT COUNT(*) FROM {s}.orders
                  WHERE order_status = 'delivered' AND order_delivered_customer_date IS NULL""",
              threshold=20),
        Check("payment_type_not_defined", "warn",
              f"SELECT COUNT(*) FROM {s}.order_payments WHERE payment_type = 'not_defined'",
              threshold=10),

        # --- freshness: at least one event must arrive within the last 2 days ---
        Check("events_freshness_2d", "warn",
              f"""SELECT CASE WHEN MAX(_ingested_at) >= current_timestamp() - INTERVAL 2 DAYS
                         THEN 0 ELSE 1 END
                  FROM {catalog}.olist_bronze.order_events"""),

        # --- reconciliation: Silver revenue must match Fact revenue ---
        Check("fact_matches_silver_revenue", "error",
              f"""SELECT CASE WHEN ABS(
                      (SELECT COALESCE(SUM(price), 0) FROM {s}.order_items) -
                      (SELECT COALESCE(SUM(price), 0) FROM {g}.fact_sales)) < 0.01
                  THEN 0 ELSE 1 END"""),
    ]


def run_checks(spark: SparkSession, checks: list[Check]) -> list[dict]:
    results = []
    for c in checks:
        bad = spark.sql(c.sql).first()[0]
        bad = int(bad or 0)
        results.append({**asdict(c), "bad_rows": bad, "passed": bad <= c.threshold})
    return results


def failed_errors(results: list[dict]) -> list[dict]:
    """Return failed checks with error severity.

    Pure Python logic, so it can be tested without a Spark session.
    """
    return [r for r in results if r["severity"] == "error" and not r["passed"]]
