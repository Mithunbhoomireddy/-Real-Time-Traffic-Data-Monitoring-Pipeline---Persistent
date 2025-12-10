# Databricks notebook source
dbutils.fs.rm("s3://traffic-pipeline/checkpoints/", recurse=True)


# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS traffic_catalog.raw.traffic_readings;
# MAGIC DROP TABLE IF EXISTS traffic_catalog.processed.valid_readings;
# MAGIC DROP TABLE IF EXISTS traffic_catalog.analytics.traffic_stats;
# MAGIC DROP TABLE IF EXISTS traffic_catalog.logs.anomaly_log;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE traffic_catalog.logs.anomaly_log (
# MAGIC   alert_ts TIMESTAMP,
# MAGIC   intersection_id INT,
# MAGIC   avg_speed_10min DOUBLE,
# MAGIC   total_flow_10min DOUBLE,
# MAGIC   avg_congestion_10min DOUBLE,
# MAGIC   window_start TIMESTAMP,
# MAGIC   window_end TIMESTAMP,
# MAGIC   congestion_flag INT,
# MAGIC   status STRING,
# MAGIC   message STRING
# MAGIC );
# MAGIC