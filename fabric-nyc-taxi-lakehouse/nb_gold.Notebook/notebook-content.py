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

# CELL ********************

p_month = "2026-07"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

p_month = "2026-08"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

p_month = "2026-09"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import datetime
from pyspark.sql import functions as F
from delta.tables import DeltaTable

load_ts = datetime.now()
csv = spark.read.option("header", True).csv("Files/bronze/zones/taxi_zone_lookup.csv")
tracked = ["borough", "zone", "service_zone"]

src = (csv.select(F.col("LocationID").cast("int").alias("location_id"),
                  F.col("Borough").alias("borough"),
                  F.col("Zone").alias("zone"), "service_zone")
          .withColumn("row_hash", F.sha2(F.concat_ws("|",
              *[F.coalesce(F.col(c), F.lit("")) for c in tracked]), 256)))

def versioned(data, valid_from):
    return (data.withColumn("valid_from", valid_from)
        .withColumn("valid_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
        .withColumn("zone_key", F.sha2(F.concat_ws("|",
            F.col("location_id"), F.col("valid_from"), F.col("row_hash")), 256)))

if not spark.catalog.tableExists("dim_zone"):
    first = F.lit("1900-01-01").cast("timestamp")
    versioned(src, first).write.saveAsTable("dim_zone")
else:
    # 1. Close current rows whose attributes changed
    (DeltaTable.forName(spark, "dim_zone").alias("t")
        .merge(src.alias("s"), "t.location_id = s.location_id AND t.is_current = true")
        .whenMatchedUpdate(condition="t.row_hash <> s.row_hash",
            set={"is_current": F.lit(False), "valid_to": F.lit(load_ts)})
        .execute())
    # 2. Insert new versions and new locations
    current = spark.table("dim_zone").filter("is_current").select("location_id")
    new = src.join(current, "location_id", "left_anti")
    versioned(new, F.lit(load_ts)).write.mode("append").saveAsTable("dim_zone")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("SELECT location_id, zone, valid_from, valid_to, is_current FROM dim_zone WHERE location_id = 1 ORDER BY valid_from").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("SELECT COUNT(*) FROM dim_zone WHERE location_id = 1").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("SELECT COUNT(*) AS rows, SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_rows FROM dim_zone").show()
spark.sql("SELECT * FROM dim_zone LIMIT 5").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

trips = spark.table("silver_trips").filter(F.col("source_month") == p_month)

def add_zone_key(data, id_col, key_name):
    d = spark.table("dim_zone").select("location_id", "zone_key", "valid_from", "valid_to")
    cond = ((F.col(id_col) == F.col("location_id"))
            & (F.col("tpep_pickup_datetime") >= F.col("valid_from"))
            & (F.col("valid_to").isNull()
               | (F.col("tpep_pickup_datetime") < F.col("valid_to"))))
    return (data.join(F.broadcast(d), cond, "left")
                .withColumnRenamed("zone_key", key_name)
                .drop("location_id", "valid_from", "valid_to"))

fact = add_zone_key(trips, "PULocationID", "pickup_zone_key")
fact = add_zone_key(fact, "DOLocationID", "dropoff_zone_key")
fact = fact.withColumn("date_key",
    F.date_format("tpep_pickup_datetime", "yyyyMMdd").cast("int"))

writer = fact.write.format("delta").mode("overwrite").partitionBy("source_month")
if spark.catalog.tableExists("fact_trips"):
    writer = writer.option("replaceWhere", f"source_month = '{p_month}'")
writer.saveAsTable("fact_trips")

(spark.table("fact_trips")
    .select("date_key", F.to_date("tpep_pickup_datetime").alias("date")).distinct()
    .withColumn("year", F.year("date")).withColumn("month", F.month("date"))
    .withColumn("day_name", F.date_format("date", "EEEE"))
    .write.mode("overwrite").saveAsTable("dim_date"))

payments = [(0, "Flex Fare"), (1, "Credit card"), (2, "Cash"), (3, "No charge"),
            (4, "Dispute"), (5, "Unknown"), (6, "Voided trip")]
(spark.createDataFrame(payments, "payment_type int, payment_name string")
    .write.mode("overwrite").saveAsTable("dim_payment"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("SELECT source_month, COUNT(*) FROM fact_trips GROUP BY source_month").show()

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
