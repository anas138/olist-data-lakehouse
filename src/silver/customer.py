from pyspark.sql import DataFrame, SparkSession

from utils import read_csv, clean_city, clean_state, check_key, save_table


def transform_customers(df: DataFrame) -> DataFrame:
    return (df
        .withColumn("customer_city", clean_city("customer_city"))
        .withColumn("customer_state", clean_state("customer_state")))


def run(spark: SparkSession) -> None:
    df = transform_customers(read_csv(spark, "olist_customers_dataset.csv"))
    check_key(df, ["customer_id"], "customers")
    save_table(df, "customers")