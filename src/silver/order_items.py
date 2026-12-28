from pyspark.sql import DataFrame, SparkSession

from utils import (TARGET_SCHEMA, read_csv, cast_columns,
                   check_key, check_orphans, save_table)


def transform_order_items(df: DataFrame) -> DataFrame:
    df = cast_columns(df, ["order_item_id"], "INT")
    df = cast_columns(df, ["shipping_limit_date"], "TIMESTAMP")
    return cast_columns(df, ["price", "freight_value"], "DECIMAL(10,2)")


def run(spark: SparkSession) -> None:
    df = transform_order_items(read_csv(spark, "olist_order_items_dataset.csv"))
    check_key(df, ["order_id", "order_item_id"], "order_items")

    for table, key in [("orders", "order_id"),
                       ("products", "product_id"),
                       ("sellers", "seller_id")]:
        check_orphans(df, spark.table(f"{TARGET_SCHEMA}.{table}"), key,
                      f"order_items -> {table}")

    save_table(df, "order_items")