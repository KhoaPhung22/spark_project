import os

import pyspark.sql.functions as f
from pyspark.sql import SparkSession

import util.config as conf
from util.logger import Log4j

if __name__ == '__main__':
    base_dir = os.path.dirname(os.path.abspath(__file__))
    print(f"base_dir: {base_dir}")

    conf_path_file = base_dir + "/spark.conf"

    conf = conf.Config(conf_path_file)
    spark_conf = conf.spark_conf
    nc_conf = conf.nc_conf

    spark = SparkSession.builder \
        .config(conf=spark_conf) \
        .getOrCreate()

    log = Log4j(spark)

    log.info(f"nc_conf: {nc_conf}")

    socket_df = spark \
        .readStream \
        .format("socket") \
        .option("host", nc_conf.host) \
        .option("port", nc_conf.port) \
        .load()

    log.info(f"isStreaming: {socket_df.isStreaming}")

    socket_df.printSchema()

    count_df = socket_df \
        .withColumn("word", f.explode(f.split("value", " "))) \
        .groupBy("word") \
        .agg(f.count("*").alias("count"))

    # Requirement 1: words with even count
    even_count_df = count_df.filter(count_df["count"] % 2 == 0)

    # Requirement 2: words with length > 1 and odd count
    odd_long_count_df = count_df \
        .filter((f.length("word") > 1) & (count_df["count"] % 2 == 1))

    # Display requirement 1
    streaming_query_1 = even_count_df.writeStream \
        .format("console") \
        .outputMode("complete") \
        .trigger(processingTime="20 seconds") \
        .option("numRows", 100) \
        .start()

    # Display requirement 2
    streaming_query_2 = odd_long_count_df.writeStream \
        .format("console") \
        .outputMode("complete") \
        .trigger(processingTime="20 seconds") \
        .option("numRows", 100) \
        .start()

    streaming_query_1.awaitTermination()
