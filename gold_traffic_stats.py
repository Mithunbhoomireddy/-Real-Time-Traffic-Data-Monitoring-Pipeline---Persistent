# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *

silver_table = "traffic_catalog.processed.valid_readings"
gold_table = "traffic_catalog.analytics.traffic_stats"
checkpoint_path = "s3://traffic-pipeline/checkpoints/gold/"

# Read Silver layer as streaming source
df = spark.readStream.table(silver_table)

gold_df = (df
    .withWatermark("event_ts", "1 hour")
    .groupBy(
        window(col("event_ts"), "10 minutes"),
        col("intersection_id")
    )
    .agg(
        avg("avg_speed_kmh").alias("avg_speed_10min"),
        sum("flow_vpm").alias("total_flow_10min"),
        avg("congestion").alias("avg_congestion_10min")
    )
    .withColumn("window_start", col("window.start"))
    .withColumn("window_end", col("window.end"))
    .drop("window")
)

# Add congestion flag
gold_df = gold_df.withColumn(
    "congestion_flag",
    when(col("avg_speed_10min") < 25, lit(1)).otherwise(lit(0))
)

# Add traffic status field
gold_df = gold_df.withColumn(
    "status",
    when(col("avg_speed_10min") < 20, "HIGH_CONGESTION")
    .when(col("avg_speed_10min") < 35, "BUSY")
    .otherwise("NORMAL")
)

gold_query = (gold_df.writeStream
              .format("delta")
              .option("checkpointLocation", checkpoint_path)
              .trigger(availableNow=True)
              .outputMode("append")
              .table(gold_table))

gold_query.awaitTermination()
print("✅ Gold aggregation completed (availableNow).")
