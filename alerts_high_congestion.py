# Databricks notebook source
import requests
import json
from pyspark.sql.functions import *

webhook_url = "<removed-secret>"

def send_slack(msg):
    try:
        requests.post(webhook_url, json={"text": msg})
    except Exception as e:
        print("Slack error:", e)

gold_df = spark.readStream.table("traffic_catalog.analytics.traffic_stats")

alerts_df = (gold_df
             .filter("status = 'HIGH_CONGESTION'")
             .withColumn(
                 "message",
                 concat(
                     lit("🚨 HIGH CONGESTION DETECTED 🚨\n"),
                     lit("Intersection: "), col("intersection_id"), lit("\n"),
                     lit("Avg Speed: "), round(col("avg_speed_10min"), 2), lit(" km/h\n"),
                     lit("Flow: "), col("total_flow_10min"), lit("\n"),
                     lit("Window: "), col("window_start"), lit(" → "), col("window_end")
                 )
             )
            )

def process_alerts(batch_df, batch_id):

    # Avoid running for empty batches
    if batch_df.count() == 0:
        print("No alerts in this batch")
        return

    # Prevent NULL messages
    batch_df = batch_df.fillna("")

    rows = batch_df.collect()

    for r in rows:
        send_slack(r["message"])

    final_df = (batch_df
                .select(
                    "intersection_id",
                    "avg_speed_10min",
                    "total_flow_10min",
                    "avg_congestion_10min",
                    "window_start",
                    "window_end",
                    "congestion_flag",
                    "status",
                    "message"
                )
                .withColumn("alert_ts", current_timestamp())
               )

    final_df.write.mode("append").saveAsTable("traffic_catalog.logs.anomaly_log")

# ❗ DO NOT clear checkpoint on every run in Jobs
# If you need to reset, do it manually in a separate maintenance notebook.
# dbutils.fs.rm("s3://traffic-pipeline/checkpoints/alerts/", recurse=True)

alert_query = (alerts_df.writeStream
               .foreachBatch(process_alerts)
               .trigger(availableNow=True)
               .option("checkpointLocation", "s3://traffic-pipeline/checkpoints/alerts/")
               .start())

alert_query.awaitTermination()
print("✅ Alerts processing completed (availableNow).")
