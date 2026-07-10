import traceback
from pyspark.sql.functions import (
    col, to_timestamp, to_date, hour, dayofmonth, month, year, lit, to_json
)
from config import get_jdbc_properties
from db import merge_staging_to_warehouse
from browser.browser import parse_browser_udf
from geo import location_udf

def foreach_batch(batch_df, batch_id):
    try:
        batch_df = batch_df.cache()
        row_count = batch_df.count()
        if row_count == 0:
            print(f"Batch {batch_id} is empty. Skipping.")
            return
        print(f"\n========== BATCH {batch_id} STARTED | ROWS: {row_count} ==========\n")
        for index, row in enumerate(batch_df.limit(3).collect(), start=1):
            print(f"Batch {batch_id} preview {index}: {row.asDict()}")
        enriched_df = (
            batch_df
            .withColumn("log_timestamp", to_timestamp(col("local_time"), "yyyy-MM-dd HH:mm:ss"))
            .withColumn("log_date",      to_date(col("log_timestamp")))
            .withColumn("log_hour",      hour(col("log_timestamp")))
            .withColumn("day",           dayofmonth(col("log_timestamp")))
            .withColumn("month",         month(col("log_timestamp")))
            .withColumn("year",          year(col("log_timestamp")))
            .withColumn("browser_name",  parse_browser_udf(col("user_agent")))
            .withColumn("os",            lit("unknown"))
            .withColumn("location_data", location_udf(col("ip")))
        )
        # Adding this to debug
        enriched_df.select("ip", "location_data").show(5, truncate=False)
        enriched_df.show(truncate=False)
        staging_df = enriched_df.select(
            lit(str(batch_id)).alias("batch_id"),
            col("id").alias("log_id"),
            lit(None).cast("string").alias("user_id"),
            col("device_id"),
            col("store_id"),
            col("product_id"),
            col("time_stamp"),
            col("log_hour"),
            col("day"),
            col("month"),
            col("year"),
            to_json(col("option")).alias("option"),
            col("api_version"),
            col("collection"),
            col("current_url"),
            col("referrer_url"),
            col("email"),
            col("user_agent"),
            col("browser_name").alias("browser"),
            col("os"),
            col("ip").alias("location_id"),
            col("location_data.country").alias("country"),
            col("location_data.region").alias("region"),
            col("location_data.city").alias("city"),
            col("location_data.latitude").alias("latitude"),
            col("location_data.longitude").alias("longitude")
        )
        jdbc_props = get_jdbc_properties()
        try:
            staging_df.write.format("jdbc") \
                .option("url",      jdbc_props["url"]) \
                .option("dbtable",  "staging_logs") \
                .option("user",     jdbc_props["user"]) \
                .option("password", jdbc_props["password"]) \
                .option("driver",   "org.postgresql.Driver") \
                .mode("append") \
                .save()
            print(f"Wrote {row_count} rows to staging_logs via Spark JDBC")
            merge_staging_to_warehouse(str(batch_id))
        except Exception as e:
            print(f"Error in staging write or merge for batch {batch_id}: {e}")
            traceback.print_exc()
    except Exception as e:
        msg = str(e).lower()
        if "interrupted" in msg or "cancelled" in msg or "interrupt" in msg:
            print(f"Batch {batch_id} interrupted (stream stopping).")
            return
        print(f"Error in foreach_batch (batch_id={batch_id}): {e}")
        traceback.print_exc()
    finally:
        try:
            batch_df.unpersist()
        except Exception:
            pass