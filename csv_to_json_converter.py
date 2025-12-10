# Databricks notebook source
from pyspark.sql.functions import *

# 1) Read CSV from Volume
csv_path = "/Volumes/traffic_catalog/raw/traffic_volume/traffic_data.csv"

df = (spark.read
      .format("csv")
      .option("header", "true")
      .option("inferSchema", "true")
      .load(csv_path)
)

print("CSV Loaded. Sample rows:")
df.show(5)

# 2) Write JSON to Volume
json_output_path = "/Volumes/traffic_catalog/raw/traffic_volume/traffic_json/"

df.write.mode("overwrite").json(json_output_path)
print("JSON files created at:", json_output_path)

# 3) Copy JSON files to S3 raw path (for Bronze Autoloader)
dbutils.fs.cp(
    "dbfs:/Volumes/traffic_catalog/raw/traffic_volume/traffic_json/",
    "s3://traffic-pipeline/raw/traffic_data/",
    recurse=True
)

print("✅ JSON copied to s3://traffic-pipeline/raw/traffic_data/")
