# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # Analyze processed taxi data (called from ADF)
# MAGIC This notebook is the target of ADF's Databricks Notebook activity. Filtering and
# MAGIC aggregation already happened upstream in the ADF Mapping Data Flow — this notebook's
# MAGIC job is just to read that output and produce the "Analyze Parquet" summary.

# COMMAND ----------

dbutils.widgets.text(
    "processed_path",
    "abfss://cpc@cpsamodule7.dfs.core.windows.net/processed",
    "Processed data path",
)
processed_path = dbutils.widgets.get("processed_path")

# COMMAND ----------

from pyspark.sql import functions as F

processed_df = spark.read.parquet(processed_path)
print(f"Processed rows: {processed_df.count()}")
processed_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Analysis: totals per vendor, and the single busiest day

# COMMAND ----------

vendor_totals = (
    processed_df
    .groupBy("VendorID")
    .agg(
        F.sum("total_rides").alias("rides_overall"),
        F.sum("total_fare").alias("fare_overall"),
        F.avg("avg_trip_distance").alias("avg_distance_overall"),
    )
    .orderBy(F.desc("rides_overall"))
)
vendor_totals.display()

busiest_day = processed_df.orderBy(F.desc("total_rides")).limit(1)
busiest_day.display()

# COMMAND ----------

# Return a short status string to the ADF activity — visible in the pipeline run's output,
# useful for confirming success without opening the notebook run itself.
row_count = processed_df.count()
dbutils.notebook.exit(f"Analyzed {row_count} aggregated rows from {processed_path}")