# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *

bronze_table = "traffic_catalog.raw.traffic_readings"
silver_table = "traffic_catalog.processed.valid_readings"
checkpoint_path = "s3://traffic-pipeline/checkpoints/silver/"

# Read from Bronze as stream
df = spark.readStream.table(bronze_table)

# CLEANING
df_clean = (df

    # Safe timestamp parsing
    .withColumn("event_ts", try_to_timestamp("timestamp"))

    # Safe casts
    .withColumn("intersection_id", expr("try_cast(intersection_id AS int)"))
    .withColumn("flow_vpm", expr("try_cast(flow_vpm AS double)"))
    .withColumn("avg_speed_kmh", expr("try_cast(avg_speed_kmh AS double)"))
    .withColumn("congestion", expr("try_cast(congestion AS double)"))

    # Filter invalid values
    .filter("event_ts IS NOT NULL")
    .filter("avg_speed_kmh > 0 AND avg_speed_kmh < 200")
    .filter("flow_vpm >= 0")

    # Remove NULL intersection_ids
    .filter("intersection_id IS NOT NULL")

    # Remove duplicates
    .dropDuplicates(["intersection_id", "event_ts"])
)

silver_query = (df_clean.writeStream
                .format("delta")
                .option("checkpointLocation", checkpoint_path)
                .trigger(availableNow=True)
                .outputMode("append")
                .table(silver_table))

silver_query.awaitTermination()
print("✅ Silver transformation completed (availableNow).")
