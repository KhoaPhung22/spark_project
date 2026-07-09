import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import spark_partition_id
#Adding year function to the import statement as it is used in the code but not imported
from pyspark.sql.functions import col,year,count
import util.config as conf
from util.logger import Log4j

if __name__ == '__main__':
    working_dir = os.getcwd()
    print(f"working_dir: {working_dir}")

    base_dir = os.path.dirname(os.path.abspath(__file__))
    print(f"base_dir: {base_dir}")

    conf_path_file = base_dir + "/spark.conf"

    spark_conf = conf.get_spark_conf(conf_path_file)

    spark = SparkSession.builder \
        .config(conf=spark_conf) \
        .getOrCreate()

    log = Log4j(spark)

    flight_time_df = spark.read.parquet("hdfs://namenode:8020/user/spark/data/source-and-sink/flight-time.parquet")

    flight_time_df.printSchema()

    flight_time_df.show()

    log.info(f"Num Partitions before: {flight_time_df.rdd.getNumPartitions()}")
    flight_time_df.groupBy(spark_partition_id()).count().show()

    partitioned_df = flight_time_df.repartition(5)
    log.info(f"Num Partitions after: {partitioned_df.rdd.getNumPartitions()}")
    partitioned_df.groupBy(spark_partition_id()).count().show()

    partitioned_df.write \
        .format("avro") \
        .mode("overwrite") \
        .option("path", "hdfs://namenode:8020/user/spark/data/sink/avro/") \
        .save()

    flight_time_df.write \
        .format("json") \
        .mode("overwrite") \
        .partitionBy("OP_CARRIER", "ORIGIN") \
        .option("path", "hdfs://namenode:8020/user/spark/data/sink/json/") \
        .option("maxRecordsPerFile", 10000) \
        .save()
    flight1_df=spark.read.json("hdfs://namenode:8020/user/spark/data/sink/json/")
    #Request 1
    result1_df=flight1_df.filter((col("DEST_CITY_NAME")=="Atlanta, GA") & (year(col("FL_DATE"))==2000) & (col("CANCELLED")==1))\
        .select("DEST","DEST_CITY_NAME","FL_DATE","ORIGIN","ORIGIN_CITY_NAME","CANCELLED")\
        .orderBy(col("FL_DATE").desc())
    result1_df.show(10,False)

    #Request 2
    flight2_df=spark.read.format("avro").load("hdfs://namenode:8020/user/spark/data/sink/avro/")
    #Request 2:
    result2_df=flight2_df.filter("CANCELLED==1")\
    .groupby("OP_CARRIER","ORIGIN")\
    .agg((count("*")).alias("NUM_CANCELLED_FLIGHT"))\
    .orderBy(col("OP_CARRIER"), col("ORIGIN"))
    #Display the result of Request 2
    result2_df.show(10,False)
    spark.stop()
