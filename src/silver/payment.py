from pyspark.sql import DataFrame, SparkSession, functions as F

from utils import read_csv, cast_columns, check_key, save_table


def transform_payments(df: DataFrame) -> DataFrame:
    df = cast_columns(df, ["payment_sequential", "payment_installments"], "INT")
    df = cast_columns(df, ["payment_value"], "DECIMAL(10,2)")

    return (df
        .withColumn("payment_type",
                    F.when(F.col("payment_type") == "not_defined", "unknown")
                     .otherwise(F.col("payment_type")))
        .withColumn("installment_validation",
                    F.when(F.col("payment_installments") == 0, "invalid: zero installment")
                     .when(F.col("payment_installments").isNull(), "missing installments")
                     .otherwise("valid")))


def run(spark: SparkSession) -> None:
    df = transform_payments(read_csv(spark, "olist_order_payments_dataset.csv"))
    check_key(df, ["order_id", "payment_sequential"], "payments")
    save_table(df, "payments")