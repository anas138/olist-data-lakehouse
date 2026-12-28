from pyspark.sql import DataFrame, SparkSession, functions as F

from utils import read_csv, cast_columns, check_key, save_table

TIMESTAMP_COLUMNS = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
]

ALLOWED_STATUS = [
    "delivered", "shipped", "canceled", "processing",
    "invoiced", "approved", "unavailable", "created",
]


def transform_orders(df: DataFrame) -> DataFrame:
    purchased = F.col("order_purchase_timestamp")
    approved = F.col("order_approved_at")
    shipped = F.col("order_delivered_carrier_date")
    delivered = F.col("order_delivered_customer_date")

    return (cast_columns(df, TIMESTAMP_COLUMNS, "TIMESTAMP")
        .withColumn("status_validation",
                    F.when(F.col("order_status").isin(ALLOWED_STATUS), "Valid")
                     .otherwise("Invalid"))
        .withColumn("date_validation",
                    F.when(delivered < purchased, "Invalid: Delivered before Purchase")
                     .when(approved < purchased, "Invalid: Approved before Purchase")
                     .when(shipped < approved, "Invalid: Shipped before Approval")
                     .when(delivered < shipped, "Invalid: Delivered before Shipped")
                     .otherwise("valid"))
        .withColumn("delivery_date_validation",
                    F.when((F.col("order_status") == "delivered") & delivered.isNull(),
                           "Invalid: Missing Delivery Date")
                     .otherwise("valid")))


def run(spark: SparkSession) -> None:
    df = transform_orders(read_csv(spark, "olist_orders_dataset.csv"))
    check_key(df, ["order_id"], "orders")
    save_table(df, "orders")