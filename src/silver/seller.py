from pyspark.sql import DataFrame, SparkSession

from utils import read_csv, clean_city, clean_state, check_key, save_table


def transform_sellers(df: DataFrame) -> DataFrame:
    return (df
        .withColumn("seller_city", clean_city("seller_city"))
        .withColumn("seller_state", clean_state("seller_state")))


def run(spark: SparkSession) -> None:
    df = transform_sellers(read_csv(spark, "olist_sellers_dataset.csv"))
    check_key(df, ["seller_id"], "sellers")
    save_table(df, "sellers")