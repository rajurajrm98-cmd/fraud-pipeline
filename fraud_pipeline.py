# Bank Fraud Alert Pipeline (Databricks notebook source)
from pyspark.sql.functions import current_timestamp, col, to_timestamp

# ---- Bronze: Auto Loader ----
src = "/Volumes/workspace/default/fraud_landing/transactions"
chk = "/Volumes/workspace/default/fraud_landing/_checkpoints/bronze"

df = (spark.readStream
      .format("cloudFiles")
      .option("cloudFiles.format", "csv")
      .option("header", "true")
      .option("cloudFiles.schemaLocation", chk + "/schema")
      .load(src)
      .withColumn("_ingest_time", current_timestamp())
      .withColumn("_source_file", col("_metadata.file_path")))

(df.writeStream
   .option("checkpointLocation", chk)
   .trigger(availableNow=True)
   .toTable("workspace.default.bronze_transactions")
   .awaitTermination())

# ---- Silver: cleaning ----
bronze = spark.table("workspace.default.bronze_transactions")
silver = (bronze
    .filter(col("customer_id").isNotNull() & (col("customer_id") != ""))
    .dropDuplicates(["txn_id"])
    .withColumn("amount", col("amount").cast("double"))
    .withColumn("txn_time", to_timestamp("txn_time"))
    .select("txn_id", "customer_id", "txn_time", "amount", "merchant", "channel"))
silver.write.mode("overwrite").saveAsTable("workspace.default.silver_transactions")

# ---- Gold: high value + suspicious ----
spark.sql("""
CREATE OR REPLACE TABLE workspace.default.gold_high_value AS
SELECT txn_id, customer_id, txn_time, amount, merchant, channel,
       CASE WHEN amount > 50000 THEN 'HIGH_VALUE' ELSE 'NORMAL' END AS flag
FROM workspace.default.silver_transactions
WHERE amount > 50000
""")

spark.sql("""
CREATE OR REPLACE TABLE workspace.default.gold_suspicious AS
SELECT customer_id, DATE(txn_time) AS txn_date,
       COUNT(*) AS txn_count, ROUND(SUM(amount), 2) AS total_amount
FROM workspace.default.silver_transactions
GROUP BY customer_id, DATE(txn_time)
HAVING COUNT(*) > 5
""")
