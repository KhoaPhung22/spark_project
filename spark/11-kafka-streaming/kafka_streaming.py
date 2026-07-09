import os

import pyspark.sql.functions as f
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import StringType, StructType, StructField, LongType, ArrayType, MapType

import util.config as conf
from util.logger import Log4j

if __name__ == '__main__':
    base_dir = os.path.dirname(os.path.abspath(__file__))
    print(f"base_dir: {base_dir}")

    conf_path_file = base_dir + "/spark.conf"

    conf = conf.Config(conf_path_file)

    spark_conf = conf.spark_conf
    kaka_conf = conf.kafka_conf

    spark = SparkSession.builder \
        .config(conf=spark_conf) \
        .getOrCreate()

    log = Log4j(spark)

    log.info(f"spark_conf: {spark_conf.getAll()}")
    log.info(f"kafka_conf: {kaka_conf.items()}")

    df = spark.readStream \
        .format("kafka") \
        .options(**kaka_conf) \
        .load()

    df.printSchema()

    # Define an example schema for JSON payloads in the `value` column.
    # Modify this schema to match the actual JSON structure you receive.
    json_schema = StructType([
    StructField("id", StringType(), True),
    StructField("time_stamp", LongType(), True),
    StructField("ip", StringType(), True),
    StructField("user_agent", StringType(), True),
    StructField("resolution", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("api_version", StringType(), True),
    StructField("store_id", LongType(), True),
    StructField("local_time", StringType(), True),
    StructField("show_recommendation", StringType(), True), 
    StructField("current_url", StringType(), True),
    StructField("referrer_url", StringType(), True),
    StructField("email_address", StringType(), True),
    StructField("collection", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("option", ArrayType(StructType([
        StructField("option_label", StringType(), True),
        StructField("option_id", LongType(), True),
        StructField("value_label", StringType(), True),
        StructField("value_id", LongType(), True),
        StructField("quality", StringType(), True),
        StructField("quality_label", StringType(), True)
    ])), True)
])


    # Parse JSON string in `value` into a structured column `data`.
    parsed = df.select(f.from_json(col("value").cast(StringType()), json_schema).alias("data"))
    parsed.printSchema()

    # Select the fields from the parsed struct so they appear as columns in the output.
    query = parsed.select("data.*") \
        .writeStream \
        .format("console") \
        .option("truncate", False) \
        .trigger(processingTime="30 seconds") \
        .start()

    query.awaitTermination()
