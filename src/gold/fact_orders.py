from pyspark.sql import DataFrame, SparkSession, functions as F

from utils import read_silver, order_keys, time_between, check_key, save_gold


def build_fact_orders(orders: DataFrame, items: DataFrame, keys: DataFrame) -> DataFrame:
    # Total the items first, so there is still one row per order after the join
    totals = items.groupBy("order_id").agg(
        F.sum(F.col("price") + F.col("freight_value"))
            .cast("decimal(14,2)").alias("order_value"),
        F.count("*").alias("item_count"))

    day = 86400
    return (orders
        .join(keys, "order_id", "left")
        .join(totals, "order_id", "left")
        # Positive = late, negative = early, null = not delivered
        .withColumn("delay_days",
                    F.datediff("order_delivered_customer_date",
                               "order_estimated_delivery_date"))
        .select(
            "order_id",
            "customer_key",
            "geography_key",
            "order_date_key",
            "order_status",
            "order_value",
            F.coalesce("item_count", F.lit(0)).alias("item_count"),
            time_between("order_purchase_timestamp", "order_approved_at", day)
                .alias("approval_days"),
            time_between("order_purchase_timestamp", "order_delivered_customer_date", day)
                .alias("delivery_days"),
            "delay_days",
            (F.col("delay_days") > 0).alias("is_late")))


def run(spark: SparkSession) -> None:
    df = build_fact_orders(read_silver(spark, "orders"),
                           read_silver(spark, "order_items"),
                           order_keys(spark))
    check_key(df, ["order_id"], "fact_orders")
    save_gold(df, "fact_orders")