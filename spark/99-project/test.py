import os
import time
import traceback
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from config import json_schema, get_kafka_conf, TRIGGER_MODE, SPARK_TRIGGER_INTERVAL
from db import ensure_database_schema
from kafka_utils import inspect_kafka_topic
from stream_processor import foreach_batch

if __name__ == "__main__":
    spark = SparkSession.builder \
        .appName("TestExternalPythonLib") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
        .getOrCreate()
    print("Start TestExternalPythonLib")

    # --- NEW: Distribute custom modules to executors ---
    spark.sparkContext.addFile("/spark/99-project/IP2LOCATION-LITE-DB1.BIN")
    spark.sparkContext.addPyFile("/spark/99-project/geo.py")
    
    # spark.sparkContext.addPyFile("/spark/99-project/db.py")
    # spark.sparkContext.addPyFile("/spark/99-project/config.py")
    # spark.sparkContext.addPyFile("/spark/99-project/kafka_utils.py")
    # spark.sparkContext.addPyFile("/spark/99-project/stream_processor.py")

    ensure_database_schema()

    # (Optional) Quick test of the browser UDF
    data_list = [
        ["Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/92.0.4515.107 Safari/537.36"],
        ["Mozilla/5.0 (Windows NT x.y; Win64; x64; rv:10.0) Gecko/20100101 Firefox/10.0"]
    ]
    df = spark.createDataFrame(data_list).toDF("user_agent")
    df.printSchema()
    from browser.browser import parse_browser_udf
    df = df.withColumn("browser", parse_browser_udf(col("user_agent")))
    df.printSchema()
    df.show(truncate=False)

    print("Starting Kafka streaming test...")
    kafka_conf = get_kafka_conf()
    sample_rows = inspect_kafka_topic(spark, kafka_conf)
    trigger_mode = TRIGGER_MODE
    if trigger_mode == "availableNow" and not sample_rows:
        print("No messages found in initial preview; stream will still run once.")

    raw_df = spark.readStream.format("kafka").options(**kafka_conf) \
                .option("maxOffsetsPerTrigger", 1000).load()
    parsed_df = raw_df.select(
        from_json(col("value").cast("string"), json_schema).alias("data")
    ).select("data.*")

    preferred = Path("/spark/99-project/checkpoints")
    try:
        preferred.mkdir(parents=True, exist_ok=True)
        checkpoint_location = f"file://{preferred}"
    except Exception as e:
        fallback = Path("/tmp/spark_checkpoints") / str(int(time.time()))
        fallback.mkdir(parents=True, exist_ok=True)
        checkpoint_location = f"file://{fallback}"
        print(f"Warning: cannot create {preferred} ({e}); using fallback {checkpoint_location}")
    print(f"Using checkpoint location: {checkpoint_location}")

    try:
        stream_writer = (
            parsed_df.writeStream
            .foreachBatch(foreach_batch)
            .option("checkpointLocation", checkpoint_location)
            .option("failOnDataLoss", "false")
            .outputMode("append")
        )
        if trigger_mode == "availableNow":
            stream_writer = stream_writer.trigger(availableNow=True)
            print("Using trigger mode: availableNow")
        else:
            interval = SPARK_TRIGGER_INTERVAL
            stream_writer = stream_writer.trigger(processingTime=interval)
            print(f"Using trigger mode: processingTime ({interval})")
        query = stream_writer.start()
        print("Stream started successfully. Processing Kafka data...")
        query.awaitTermination()
        print("Finished processing Kafka data.")
    except Exception as e:
        print(f"Error starting streaming query: {e}")
        traceback.print_exc()
    finally:
        print("Stop TestExternalPythonLib")
        spark.stop()