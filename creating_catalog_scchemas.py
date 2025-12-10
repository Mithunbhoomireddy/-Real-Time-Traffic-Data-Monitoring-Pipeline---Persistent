# Databricks notebook source
# MAGIC %sql
# MAGIC LIST 's3://traffic-pipeline/';
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS traffic_catalog;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS traffic_catalog.raw;
# MAGIC CREATE SCHEMA IF NOT EXISTS traffic_catalog.processed;
# MAGIC CREATE SCHEMA IF NOT EXISTS traffic_catalog.analytics;
# MAGIC CREATE SCHEMA IF NOT EXISTS traffic_catalog.logs;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS traffic_catalog.logs.anomaly_log (
# MAGIC   alert_ts TIMESTAMP,
# MAGIC   intersection_id INT,
# MAGIC   avg_speed_10min DOUBLE,
# MAGIC   total_flow_10min DOUBLE,
# MAGIC   window_start TIMESTAMP,
# MAGIC   window_end TIMESTAMP,
# MAGIC   status STRING,
# MAGIC   message STRING
# MAGIC );