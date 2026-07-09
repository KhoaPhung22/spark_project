import os

from pyspark.sql import SparkSession
from pyspark.streaming import StreamingContext

import util.config as conf
from util.logger import Log4j

if __name__ == "__main__":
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

    # Create a local StreamingContext with two working thread and batch interval of 1 second
    sc = spark.sparkContext
    ssc = StreamingContext(sc, 20)

    # Create a DStream that will connect to hostname:port, like localhost:9999
    lines = ssc.socketTextStream(nc_conf.host, nc_conf.port)

    # Split each line into words and drop empty values
    words = lines.flatMap(lambda line: line.split())

    # Count each word in each batch
    pairs = words.map(lambda word: (word, 1))
    wordCounts = pairs.reduceByKey(lambda x, y: x + y)

    # Requirement 1: word count is even
    even_count = wordCounts.filter(lambda kv: kv[1] % 2 == 0)
    even_count.print()

    # Requirement 2: word length > 1 and count is odd
    odd_long_count = wordCounts.filter(lambda kv: len(kv[0]) > 1 and kv[1] % 2 == 1)
    odd_long_count.print()
    ssc.start()  # Start the computation
    ssc.awaitTermination()  # Wait for the computation to terminate
