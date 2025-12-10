# Databricks notebook source
from pyspark.sql.functions import *

raw_path = "s3://traffic-pipeline/raw/traffic_data/"
bronze_table = "traffic_catalog.raw.traffic_readings"
checkpoint_path = "s3://traffic-pipeline/checkpoints/bronze/"
schema_path = "s3://traffic-pipeline/schema/bronze/"  # for Autoloader schema

# Read JSON from S3 using Autoloader
df = (spark.readStream
      .format("cloudFiles")
      .option("cloudFiles.format", "json")
      .option("cloudFiles.schemaLocation", schema_path)
      .load(raw_path))

df_bronze = (df
             .withColumn("ingestion_ts", current_timestamp())
             .withColumn("source_file", col("_metadata.file_path"))
            )

bronze_query = (df_bronze.writeStream
                .format("delta")
                .option("checkpointLocation", checkpoint_path)
                .outputMode("append")
                .trigger(availableNow=True)
                .table(bronze_table))

bronze_query.awaitTermination()
print("✅ Bronze ingestion completed (availableNow).")
