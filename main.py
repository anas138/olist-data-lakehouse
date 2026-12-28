import importlib
import sys
from pathlib import Path

from pyspark.sql import SparkSession


try:
    SCRIPT = __file__
except NameError:
    SCRIPT = sys.argv[0]

SRC = Path(SCRIPT).resolve().parent / "src"

# layer name: (folder, modules in run order)
LAYERS = {
    "bronze": ("bronz", ["ingest"]),
    "silver": ("silver", ["orders", "payment", "review", "products",
                          "customer", "seller", "order_items", "geolocation"]),
    "gold": ("gold", ["dim_customer", "dim_product", "dim_seller", "dim_date",
                      "dim_geography", "fact_order_item", "fact_orders",
                      "fact_payments", "fact_review"]),
}


def run_layer(spark: SparkSession, layer: str) -> None:
    folder, modules = LAYERS[layer]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS workspace.{layer}")

    path = str(SRC / folder)
    sys.path.insert(0, path)
    # silver and gold each have their own utils.py, so forget the previous one
    sys.modules.pop("utils", None)
    try:
        for name in modules:
            print(f"running {folder}/{name}")
            importlib.import_module(name).run(spark)
    finally:
        sys.path.remove(path)


def main() -> None:
    spark = SparkSession.builder.getOrCreate()
    # With no parameter, run every layer in order
    layers = sys.argv[1:] or list(LAYERS)
    for layer in layers:
        run_layer(spark, layer)


if __name__ == "__main__":
    main()