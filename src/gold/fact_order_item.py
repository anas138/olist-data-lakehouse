from pyspark.sql import DataFrame, SparkSession, functions as F

from utils import read_silver, read_gold, order_keys, check_key, save_gold


def build_fact_order_items(items: DataFrame, keys: DataFrame,
                           dim_product: DataFrame, dim_seller: DataFrame) -> DataFrame:
    return (items
        .join(keys, "order_id", "left")
        .join(dim_product.select("product_key", "product_id"), "product_id", "left")
        .join(dim_seller.select("seller_key", "seller_id"), "seller_id", "left")
        .select(
            "order_id",
            "order_item_id",
            "customer_key",
            "geography_key",
            F.coalesce("product_key", F.lit(-1)).alias("product_key"),
            F.coalesce("seller_key", F.lit(-1)).alias("seller_key"),
            "order_date_key",
            "price",
            "freight_value",
            (F.col("price") + F.col("freight_value"))
                .cast("decimal(12,2)").alias("item_total")))


def run(spark: SparkSession) -> None:
    df = build_fact_order_items(read_silver(spark, "order_items"),
                                order_keys(spark),
                                read_gold(spark, "dim_product"),
                                read_gold(spark, "dim_seller"))
    check_key(df, ["order_id", "order_item_id"], "fact_order_items")
    save_gold(df, "fact_order_items")