from pyspark.sql import SparkSession

from utils import read_silver, add_surrogate_key, check_key, save_gold


def run(spark: SparkSession) -> None:
    df = add_surrogate_key(read_silver(spark, "products"),
                           "product_id", "product_key")
    check_key(df, ["product_key"], "dim_product")
    save_gold(df, "dim_product")