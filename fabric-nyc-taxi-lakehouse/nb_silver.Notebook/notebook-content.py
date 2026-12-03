# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "5a3f296d-a61b-48f5-9521-13af6287329e",
# META       "default_lakehouse_name": "lh_taxi",
# META       "default_lakehouse_workspace_id": "443350a6-c493-4f90-ac38-25a25eb15796",
# META       "known_lakehouses": [
# META         {
# META           "id": "5a3f296d-a61b-48f5-9521-13af6287329e"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

p_month = "2026-09"
p_run_id = "manual"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.window import Window

started = datetime.now()
raw = spark.read.parquet(f"Files/bronze/yellow/yellow_tripdata_{p_month}.parquet")

# Fixed names and types protect against differences between monthly files
schema = {
    "VendorID": "int", "tpep_pickup_datetime": "timestamp",
    "tpep_dropoff_datetime": "timestamp", "passenger_count": "int",
    "trip_distance": "double", "PULocationID": "int", "DOLocationID": "int",
    "payment_type": "int", "fare_amount": "double",
    "tip_amount": "double", "total_amount": "double"
}
df = raw.select([F.col(c).cast(t).alias(c) for c, t in schema.items()])

same_row = Window.partitionBy(*schema.keys()).orderBy(F.lit(1))
pickup, dropoff = F.col("tpep_pickup_datetime"), F.col("tpep_dropoff_datetime")

reason = (
    F.when(pickup.isNull() | dropoff.isNull(), "missing_time")
     .when(dropoff <= pickup, "invalid_duration")
     .when(F.date_format(pickup, "yyyy-MM") != p_month, "outside_month")
     .when(F.col("PULocationID").isNull() | F.col("DOLocationID").isNull(), "missing_location")
     .when(F.col("trip_distance").isNull() | (F.col("trip_distance") <= 0), "invalid_distance")
     .when(F.col("total_amount").isNull() | (F.col("total_amount") < 0), "invalid_amount")
     .when(F.col("rn") > 1, "duplicate")
)

checked = (df.withColumn("rn", F.row_number().over(same_row))
             .withColumn("reject_reason", reason)
             .withColumn("source_month", F.lit(p_month))
             .drop("rn"))

def replace_month(data, table):
    writer = data.write.format("delta").mode("overwrite").partitionBy("source_month")
    if spark.catalog.tableExists(table):
        writer = writer.option("replaceWhere", f"source_month = '{p_month}'")
    writer.saveAsTable(table)

good = checked.filter("reject_reason IS NULL").drop("reject_reason")
bad = checked.filter("reject_reason IS NOT NULL")
replace_month(good, "silver_trips")
replace_month(bad, "quarantine_trips")

rows_read = df.count()
rows_loaded = spark.table("silver_trips").filter(F.col("source_month") == p_month).count()
audit = [(p_run_id, p_month, rows_read, rows_loaded, rows_read - rows_loaded,
          started, datetime.now())]
spark.createDataFrame(audit, "run_id string, source_month string, rows_read long, "
    "rows_loaded long, rows_rejected long, started_at timestamp, ended_at timestamp"
).write.mode("append").saveAsTable("audit_load")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("SELECT source_month, COUNT(*) FROM silver_trips GROUP BY source_month ORDER BY source_month").show()
spark.table("audit_load").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("SELECT source_month, COUNT(*) FROM silver_trips GROUP BY source_month ORDER BY source_month").show()
spark.sql("SELECT source_month, COUNT(*) FROM fact_trips GROUP BY source_month ORDER BY source_month").show()
spark.table("audit_load").orderBy("started_at", ascending=False).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import time
q = """SELECT pickup_zone_key, COUNT(*) AS trips, SUM(total_amount) AS revenue
       FROM fact_trips WHERE source_month = '2026-09' GROUP BY pickup_zone_key"""
t = time.time(); spark.sql(q).collect(); print(time.time() - t)
spark.sql("DESCRIBE DETAIL fact_trips").select("numFiles", "sizeInBytes").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("OPTIMIZE fact_trips VORDER")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import time
q = """SELECT pickup_zone_key, COUNT(*) AS trips, SUM(total_amount) AS revenue
       FROM fact_trips WHERE source_month = '2026-09' GROUP BY pickup_zone_key"""
for _ in range(3):
    t = time.time(); spark.sql(q).collect(); print(round(time.time() - t, 2), "seconds")
spark.sql("DESCRIBE DETAIL fact_trips").select("numFiles", "sizeInBytes").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("OPTIMIZE fact_trips VORDER")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import time
q_one = """SELECT pickup_zone_key, COUNT(*) AS trips, SUM(total_amount) AS revenue
           FROM fact_trips WHERE source_month = '2026-09' GROUP BY pickup_zone_key"""
q_all = """SELECT pickup_zone_key, COUNT(*) AS trips, SUM(total_amount) AS revenue
           FROM fact_trips GROUP BY pickup_zone_key"""
for name, q in [("one month", q_one), ("all months", q_all)]:
    spark.sql(q).collect()  # warm-up
    t = time.time(); spark.sql(q).collect(); print(name, round(time.time() - t, 2), "seconds")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql(q_one).explain()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("SELECT source_month, COUNT(*) FROM fact_trips GROUP BY source_month ORDER BY source_month").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("SELECT source_month, reject_reason, COUNT(*) AS rows FROM quarantine_trips GROUP BY source_month, reject_reason ORDER BY source_month, rows DESC").show(50, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
