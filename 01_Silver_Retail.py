# Databricks notebook source
from pyspark.sql import functions as F

catalog = "retaildatabricks_ck26"
base_path = "abfss://retailproject@retailadls26.dfs.core.windows.net/bronze"

for schema in ["bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

print("schemas ready")

# COMMAND ----------

df_customers = spark.read.parquet(f"{base_path}/customers")
print("customers bronze rows:", df_customers.count())
display(df_customers)

# COMMAND ----------

tables = {
    "customers": ["customer_id", "source_system"],
    "products": ["product_id", "source_system"],
    "stores": ["store_id", "source_system"],
    "orders": ["order_id", "source_system"],
    "order_items": ["order_item_id", "source_system"],
    "payments": ["payment_id", "source_system"],
}

for table, keys in tables.items():
    df = spark.read.parquet(f"{base_path}/{table}")

    for c in df.columns:
        df = df.withColumnRenamed(c, c.strip().lower())

    if "source" in df.columns:
        df = df.drop("source")

    for c, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(c, F.trim(F.col(c)))

    df = (
        df.dropDuplicates(keys)
          .withColumn("silver_processed_at", F.current_timestamp())
    )

    target = f"{catalog}.silver.{table}"
    (
        df.write.format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .saveAsTable(target)
    )
    print(table, "silver rows:", df.count(), "->", target)

print("Silver completed")