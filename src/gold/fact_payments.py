from pyspark.sql import SparkSession

from utils import read_silver, order_keys, check_key, save_gold


def run(spark: SparkSession) -> None:
    df = (read_silver(spark, "payments")
        .join(order_keys(spark), "order_id", "left")
        .select(
            "order_id", "payment_sequential",
            "customer_key", "geography_key", "order_date_key",
            "payment_type", "payment_installments", "payment_value"))

    check_key(df, ["order_id", "payment_sequential"], "fact_payments")
    save_gold(df, "fact_payments")