from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.window import Window

from utils import read_silver, add_surrogate_key, check_key, save_gold


def build_dim_customer(customers: DataFrame, orders: DataFrame) -> DataFrame:
    # Latest location = the one on the customer's most recent order
    latest_first = Window.partitionBy("customer_unique_id").orderBy(
        F.col("order_purchase_timestamp").desc_nulls_last(), "customer_id")

    df = (customers
        .join(orders.select("customer_id", "order_purchase_timestamp"),
              "customer_id", "left")
        .withColumn("rn", F.row_number().over(latest_first))
        .filter("rn = 1")
        .select("customer_unique_id", "customer_zip_code_prefix",
                "customer_city", "customer_state"))

    return add_surrogate_key(df, "customer_unique_id", "customer_key")


def run(spark: SparkSession) -> None:
    df = build_dim_customer(read_silver(spark, "customers"),
                            read_silver(spark, "orders"))
    check_key(df, ["customer_key"], "dim_customer")
    save_gold(df, "dim_customer")