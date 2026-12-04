"""
Constants for the Olist Lakehouse project.
"""

LANDING = "olist_landing"
BRONZE = "olist_bronze"
SILVER = "olist_silver"
GOLD = "olist_gold"

# Table names → Source CSV filenames
SOURCE_TABLES: dict[str, str] = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}


def raw_path(catalog: str) -> str:
    """Path to raw CSV files (one subfolder per table)."""
    return f"/Volumes/{catalog}/{LANDING}/raw/olist"


def feed_path(catalog: str) -> str:
    """Path to daily JSON event files."""
    return f"/Volumes/{catalog}/{LANDING}/raw/feeds/order_events"


def checkpoint_path(catalog: str) -> str:
    """Path to streaming checkpoints."""
    return f"/Volumes/{catalog}/{BRONZE}/checkpoints"


def fq(catalog: str, schema: str, table: str) -> str:
    """Return a fully qualified table name, e.g. workspace.olist_bronze.orders."""
    return f"{catalog}.{schema}.{table}"