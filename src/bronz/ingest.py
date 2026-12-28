from pyspark.sql import SparkSession, functions as F

RAW_PATH = "/Volumes/workspace/sales/landing/archive (1)"
BRONZE_SCHEMA = "workspace.bronze"

FILES = [
    "olist_orders_dataset",
    "olist_order_items_dataset",
    "olist_order_payments_dataset",
    "olist_order_reviews_dataset",
    "olist_products_dataset",
    "olist_customers_dataset",
    "olist_sellers_dataset",
    "olist_geolocation_dataset",
    "product_category_name_translation",
]


def run(spark: SparkSession) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {BRONZE_SCHEMA}")

    for name in FILES:
        # Keep the data as it is: every column stays text
        df = (spark.read
              .option("header", True)
              .option("multiLine", True)
              .option("quote", '"')
              .option("escape", '"')
              .option("encoding", "UTF-8")
              .csv(f"{RAW_PATH}/{name}.csv")
              .select("*",
                      F.col("_metadata.file_path").alias("source_file"),
                      F.current_timestamp().alias("loaded_at")))

        (df.write
           .mode("overwrite")
           .option("overwriteSchema", True)
           .saveAsTable(f"{BRONZE_SCHEMA}.{name}"))
        print(f"bronze loaded: {name}")