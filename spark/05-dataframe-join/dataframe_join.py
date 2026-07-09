import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, to_date, year 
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

    flight_time_df1 = spark.read.json("hdfs://namenode:8020/user/spark/data/dataframe-join/d1/")
    flight_time_df2 = spark.read.json("hdfs://namenode:8020/user/spark/data/dataframe-join/d2/")

    log.info("flight_time_df1 schema:")
    flight_time_df1.printSchema()

    log.info("flight_time_df2 schema:")
    flight_time_df2.printSchema()

    join_df = flight_time_df1.join(flight_time_df2, "id", "inner")

    log.info("join_df schema:")
    join_df.printSchema()

    join_df.show()
    cancelled_flighted_to_AtlantaGA_2000_df = join_df.filter(
        (col("DEST_CITY_NAME") == "Atlanta, GA")
        & (col("CANCELLED") == 1)
        & (year(to_date(col("FL_DATE"), "M/d/yyyy")) == 2000)
    ).select(
        "id",
        "DEST",
        "DEST_CITY_NAME",
        "FL_DATE",
        "ORIGIN",
        "ORIGIN_CITY_NAME",
        "CANCELLED"
    )
    log.info("cancelled_flighted_to_AtlantaGA_2000_df schema:")
    cancelled_flighted_to_AtlantaGA_2000_df.show()

    # cancelled_flights_by_dest_year_df = join_df.filter(
    #     col("CANCELLED") == 1
    # ).groupBy(
    #     col("DEST"),
    #     year(to_date(col("FL_DATE"), "M/d/yyyy")).alias("FL_YEAR")
    # ).agg(
    #     count("*").alias("NUM_CANCELLED_FLIGHT")
    # ).orderBy(
    #     col("DEST"),
    #     col("FL_YEAR")
    # )

    # log.info("cancelled_flights_by_dest_year_df schema:")
    # cancelled_flights_by_dest_year_df.show()
    cancelled_flights_by_dest_year_df = join_df.filter(
        col("CANCELLED") == 1
    ).groupBy("DEST",year(to_date(col("FL_DATE"), "M/d/yyyy")).alias("FL_YEAR")) \
    .agg(count("*").alias("NUM_CANCELLED_FLIGHT")) \
    .orderBy(col("DEST"), col("FL_YEAR"))
    
    log.info("cancelled_flights_by_dest_year_df schema:")
    cancelled_flights_by_dest_year_df.show()

    spark.stop()
