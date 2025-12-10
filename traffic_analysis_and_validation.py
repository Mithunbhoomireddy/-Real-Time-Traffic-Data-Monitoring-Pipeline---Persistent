# Databricks notebook source
# MAGIC %md
# MAGIC ### 1. Check CATALOG and SCHEMAS

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CATALOGS;
# MAGIC
# MAGIC SHOW SCHEMAS IN traffic_catalog;
# MAGIC
# MAGIC SHOW TABLES IN traffic_catalog.raw;
# MAGIC SHOW TABLES IN traffic_catalog.processed;
# MAGIC SHOW TABLES IN traffic_catalog.analytics;
# MAGIC SHOW TABLES IN traffic_catalog.logs;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Validate Bronze Layer

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Number of raw records
# MAGIC SELECT COUNT(*) AS bronze_count
# MAGIC FROM traffic_catalog.raw.traffic_readings;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Look at sample raw data
# MAGIC SELECT *
# MAGIC FROM traffic_catalog.raw.traffic_readings
# MAGIC LIMIT 10;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Check schema inferred by Autoloader
# MAGIC DESCRIBE TABLE traffic_catalog.raw.traffic_readings;

# COMMAND ----------

# MAGIC %md
# MAGIC ###3. Validate Silver Layer (Cleaned Data) 

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Number of cleaned records
# MAGIC SELECT COUNT(*) AS silver_count
# MAGIC FROM traffic_catalog.processed.valid_readings;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Display some cleaned rows
# MAGIC SELECT *
# MAGIC FROM traffic_catalog.processed.valid_readings
# MAGIC LIMIT 10;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Check for any NULL values after cleaning
# MAGIC SELECT 
# MAGIC     COUNT(*) AS null_intersection_id
# MAGIC FROM traffic_catalog.processed.valid_readings
# MAGIC WHERE intersection_id IS NULL;

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Compare Bronze vs Silver Record Counts

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   'bronze_count' AS category, (SELECT COUNT(*) FROM traffic_catalog.raw.traffic_readings) AS value
# MAGIC UNION ALL
# MAGIC SELECT 'silver_count', (SELECT COUNT(*) FROM traffic_catalog.processed.valid_readings)
# MAGIC UNION ALL
# MAGIC SELECT 'dropped_records', 
# MAGIC        ((SELECT COUNT(*) FROM traffic_catalog.raw.traffic_readings) -
# MAGIC         (SELECT COUNT(*) FROM traffic_catalog.processed.valid_readings));
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ###  5. Validate Gold Aggregations 

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Total aggregated rows
# MAGIC SELECT COUNT(*) AS gold_count
# MAGIC FROM traffic_catalog.analytics.traffic_stats;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sample aggregation data
# MAGIC SELECT *
# MAGIC FROM traffic_catalog.analytics.traffic_stats
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Check schema
# MAGIC DESCRIBE TABLE traffic_catalog.analytics.traffic_stats;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM traffic_catalog.analytics.traffic_stats
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6. Traffic Status Distribution
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT status, COUNT(*) AS count
# MAGIC FROM traffic_catalog.analytics.traffic_stats
# MAGIC GROUP BY status
# MAGIC ORDER BY count DESC;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7. Check HIGH CONGESTION events

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM traffic_catalog.analytics.traffic_stats
# MAGIC WHERE status = 'HIGH_CONGESTION'
# MAGIC ORDER BY window_start DESC
# MAGIC LIMIT 20;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8. Validate Alerts Log Table

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Number of alerts generated
# MAGIC SELECT COUNT(*) AS alert_count
# MAGIC FROM traffic_catalog.logs.anomaly_log;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Recent alerts
# MAGIC SELECT *
# MAGIC FROM traffic_catalog.logs.anomaly_log
# MAGIC ORDER BY alert_ts DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ### 9. Compare Alerts vs Gold Events

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'gold_high_congestion' AS category,
# MAGIC        COUNT(*) AS value
# MAGIC FROM traffic_catalog.analytics.traffic_stats
# MAGIC WHERE status = 'HIGH_CONGESTION'
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'logged_alerts',
# MAGIC        COUNT(*)
# MAGIC FROM traffic_catalog.logs.anomaly_log;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 10. Validate Window Consistency

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC     window_start,
# MAGIC     window_end,
# MAGIC     AVG(avg_speed_10min) AS avg_speed,
# MAGIC     COUNT(*) AS records
# MAGIC FROM traffic_catalog.analytics.traffic_stats
# MAGIC GROUP BY window_start, window_end
# MAGIC ORDER BY window_start DESC
# MAGIC LIMIT 20;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 11. Full Data Quality Report

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     -- Raw data issues
# MAGIC     (SELECT COUNT(*) FROM traffic_catalog.raw.traffic_readings WHERE timestamp IS NULL) AS null_timestamp_raw,
# MAGIC
# MAGIC     -- Silver data validations
# MAGIC     (SELECT COUNT(*) FROM traffic_catalog.processed.valid_readings WHERE avg_speed_kmh <= 0 OR avg_speed_kmh >= 200) AS invalid_speed_silver,
# MAGIC
# MAGIC     (SELECT COUNT(*) FROM traffic_catalog.processed.valid_readings WHERE event_ts IS NULL) AS null_event_ts_silver,
# MAGIC
# MAGIC     -- Gold validations
# MAGIC     (SELECT COUNT(*) FROM traffic_catalog.analytics.traffic_stats WHERE avg_speed_10min IS NULL) AS null_avg_speed_gold;
# MAGIC