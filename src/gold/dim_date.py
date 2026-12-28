from pyspark.sql import DataFrame, SparkSession, functions as F

from utils import read_silver, date_key, check_key, save_gold


def build_dim_date(orders: DataFrame, reviews: DataFrame) -> DataFrame:
    dates = (orders.select(F.to_date("order_purchase_timestamp").alias("d"))
        .union(orders.select(F.to_date("order_estimated_delivery_date")))
        .union(orders.select(F.to_date("order_delivered_customer_date")))
        .union(reviews.select(F.to_date("review_answer_timestamp"))))

    # Full calendar years, with no gaps
    limits = dates.agg(
        F.trunc(F.min("d"), "year").alias("start"),
        F.make_date(F.year(F.max("d")), F.lit(12), F.lit(31)).alias("end"))

    calendar = (limits
        .select(F.explode(F.sequence("start", "end")).alias("date"))
        .select(
            date_key("date").alias("date_key"),
            "date",
            F.year("date").alias("year"),
            F.quarter("date").alias("quarter"),
            F.month("date").alias("month"),
            F.date_format("date", "MMMM").alias("month_name"),
            F.dayofmonth("date").alias("day"),
            F.date_format("date", "EEEE").alias("day_name"),
            F.dayofweek("date").isin(1, 7).alias("is_weekend")))

    unknown = orders.sparkSession.range(1).select(
        *[F.lit(-1 if f.name == "date_key" else None).cast(f.dataType).alias(f.name)
          for f in calendar.schema.fields])

    return calendar.unionByName(unknown)


def run(spark: SparkSession) -> None:
    df = build_dim_date(read_silver(spark, "orders"),
                        read_silver(spark, "reviews"))
    check_key(df, ["date_key"], "dim_date")
    save_gold(df, "dim_date")