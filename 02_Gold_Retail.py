# Databricks notebook source
catalog = "retaildatabricks_ck26"

for table in ["customers", "products", "stores", "orders", "order_items", "payments"]:
    df = spark.table(f"{catalog}.silver.{table}")
    print("\n", table, df.count())
    print(df.columns)

# COMMAND ----------

from pyspark.sql import functions as F

def save_gold(df, table):
    target = f"{catalog}.gold.{table}"
    (
        df.write.format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .saveAsTable(target)
    )
    print(table, df.count(), "->", target)

customers = spark.table(f"{catalog}.silver.customers")
products = spark.table(f"{catalog}.silver.products")
stores = spark.table(f"{catalog}.silver.stores")

dim_customer = customers.select(
    F.concat_ws("_", "source_system", "customer_id").alias("customer_key"),
    "customer_id",
    F.concat_ws(" ", "first_name", "last_name").alias("customer_name"),
    "email", "city", "state", "signup_date", "source_system"
)

dim_product = products.select(
    F.concat_ws("_", "source_system", "product_id").alias("product_key"),
    "product_id", "product_name", "category", "brand",
    F.col("unit_price").alias("current_unit_price"),
    "source_system"
)

dim_store = stores.select(
    F.concat_ws("_", "source_system", "store_id").alias("store_key"),
    "store_id", "store_name", "city", "state", "source_system"
)

save_gold(dim_customer, "dim_customer")
save_gold(dim_product, "dim_product")
save_gold(dim_store, "dim_store")

# COMMAND ----------

orders = spark.table(f"{catalog}.silver.orders")
order_items = spark.table(f"{catalog}.silver.order_items")
payments = spark.table(f"{catalog}.silver.payments")

fact_orders = (
    order_items.alias("oi")
    .join(orders.alias("o"), ["order_id", "source_system"], "inner")
    .select(
        F.concat_ws("_", F.col("o.source_system"), F.col("o.order_id")).alias("order_key"),
        F.col("o.order_id"),
        F.col("oi.order_item_id"),
        F.concat_ws("_", F.col("o.source_system"), F.col("o.customer_id")).alias("customer_key"),
        F.concat_ws("_", F.col("oi.source_system"), F.col("oi.product_id")).alias("product_key"),
        F.concat_ws("_", F.col("o.source_system"), F.col("o.store_id")).alias("store_key"),
        F.to_date("o.order_date").alias("order_date"),
        F.date_format("o.order_date", "yyyyMMdd").cast("int").alias("date_key"),
        "o.order_status",
        "oi.quantity",
        F.col("oi.unit_price"),
        "oi.discount_pct",
        F.round(F.col("oi.quantity") * F.col("oi.unit_price") * (1 - F.col("oi.discount_pct") / 100), 2).alias("line_amount"),
        F.col("o.source_system")
    )
)

fact_payments = payments.select(
    F.concat_ws("_", "source_system", "payment_id").alias("payment_key"),
    "payment_id",
    F.concat_ws("_", "source_system", "order_id").alias("order_key"),
    "order_id",
    F.to_date("payment_date").alias("payment_date"),
    F.date_format("payment_date", "yyyyMMdd").cast("int").alias("date_key"),
    "payment_method", "payment_status", "amount", "source_system"
)

dim_date = (
    orders.select(F.to_date("order_date").alias("date"))
    .union(payments.select(F.to_date("payment_date").alias("date")))
    .dropDuplicates()
    .select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.month("date").alias("month"),
        F.dayofmonth("date").alias("day"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.date_format("date", "EEEE").alias("day_name")
    )
)

save_gold(dim_date, "dim_date")
save_gold(fact_orders, "fact_orders")
save_gold(fact_payments, "fact_payments")
print("Gold completed")