from pyspark.sql import SparkSession

from utils import read_silver, add_surrogate_key, check_key, save_gold


def run(spark: SparkSession) -> None:
    df = add_surrogate_key(read_silver(spark, "sellers"),
                           "seller_id", "seller_key")
    check_key(df, ["seller_key"], "dim_seller")
    save_gold(df, "dim_seller")