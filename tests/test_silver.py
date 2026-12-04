from datetime import datetime
from decimal import Decimal

from olist import silver as sv


def str_df(spark, rows, cols):
    """สร้าง DataFrame ที่ทุกคอลัมน์เป็น string เหมือน Bronze
    (ต้องระบุ schema เอง เพราะคอลัมน์ที่เป็น None ทั้งหมด Spark เดาชนิดไม่ได้)"""
    return spark.createDataFrame(rows, ", ".join(f"{c} string" for c in cols))


def test_orders_types_and_late_flag(spark):
    raw = str_df(spark,
        [
            # ส่งช้า 2 วัน
            ("o1", "c1", " Delivered ", "2018-01-01 10:00:00", None, None,
             "2018-01-12 09:00:00", "2018-01-10 00:00:00"),
            # ส่งตรงเวลา (วันเดียวกับวันกำหนด ไม่นับว่าช้า)
            ("o2", "c2", "delivered", "2018-01-01 10:00:00", None, None,
             "2018-01-10 20:00:00", "2018-01-10 00:00:00"),
            # ยังไม่ส่ง + timestamp เสีย
            ("o3", "c3", "shipped", "not-a-date", None, None, None, "2018-01-10 00:00:00"),
        ],
        ["order_id", "customer_id", "order_status", *sv.ORDER_TS_COLS],
    )
    out = {r.order_id: r for r in sv.transform_orders(raw).collect()}

    assert out["o1"].order_status == "delivered"                 # trim + lower
    assert out["o1"].is_late is True
    assert out["o1"].delivery_days == 11
    assert out["o2"].is_late is False
    assert out["o3"].is_late is None
    assert out["o3"].order_purchase_timestamp is None            # try_cast → NULL ไม่ใช่ crash
    assert isinstance(out["o1"].order_purchase_timestamp, datetime)


def test_orders_dedup(spark):
    row = ("o1", "c1", "delivered", "2018-01-01 10:00:00", None, None, None, None)
    raw = str_df(spark, [row, row], ["order_id", "customer_id", "order_status", *sv.ORDER_TS_COLS])
    assert sv.transform_orders(raw).count() == 1


def test_reviews_keep_latest_per_order(spark):
    raw = str_df(spark,
        [
            ("r1", "o1", "3", None, None, "2018-01-01 00:00:00", "2018-01-02 00:00:00"),
            ("r2", "o1", "5", None, None, "2018-01-05 00:00:00", "2018-01-06 00:00:00"),  # ล่าสุด
            ("r3", "o2", "9", None, None, "2018-01-01 00:00:00", "2018-01-02 00:00:00"),  # score ผิด
        ],
        ["review_id", "order_id", "review_score", "review_comment_title",
         "review_comment_message", "review_creation_date", "review_answer_timestamp"],
    )
    out = sv.transform_reviews(raw).collect()
    assert len(out) == 1
    assert out[0].review_id == "r2" and out[0].review_score == 5


def test_products_category_fallback(spark):
    products = str_df(spark,
        [("p1", "beleza_saude", "10", "100", "1", "200.0", "10", "10", "10"),
         ("p2", "categoria_nova", "10", "100", "1", "200", "10", "10", "10"),
         ("p3", None, "10", "100", "1", "200", "10", "10", "10")],
        ["product_id", "product_category_name", "product_name_lenght", "product_description_lenght",
         "product_photos_qty", "product_weight_g", "product_length_cm", "product_height_cm",
         "product_width_cm"],
    )
    translation = spark.createDataFrame([("beleza_saude", "health_beauty")],
                                        ["product_category_name", "product_category_name_english"])
    out = {r.product_id: r for r in sv.transform_products(products, translation).collect()}

    assert out["p1"].product_category == "health_beauty"      # มีคำแปล
    assert out["p2"].product_category == "categoria_nova"     # ไม่มีคำแปล → ชื่อเดิม
    assert out["p3"].product_category == "unknown"            # ไม่มีหมวด
    assert out["p1"].product_weight_g == 200                  # '200.0' → 200
    assert "product_name_length" in out["p1"].asDict()        # แก้ชื่อที่สะกดผิดแล้ว


def test_items_money_is_decimal(spark):
    raw = str_df(spark,
        [("o1", "1", "p1", "s1", "2018-01-01 00:00:00", "10.10", "0.20")],
        ["order_id", "order_item_id", "product_id", "seller_id",
         "shipping_limit_date", "price", "freight_value"],
    )
    r = sv.transform_order_items(raw).first()
    assert r.price + r.freight_value == Decimal("10.30")