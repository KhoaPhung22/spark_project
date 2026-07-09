import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as f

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

    summary_df = spark.read.parquet("hdfs://namenode:8020/user/spark/data/window-function/summary.parquet")

    log.info("summary_df schema:")
    summary_df.printSchema()

    log.info("summary_df:")
    summary_df.show()
# Request 1:
    country_window = Window.partitionBy("Country") \
        .orderBy(f.col("InvoiceValue").desc())

    row_num_df = summary_df.withColumn("RowNum", f.row_number().over(country_window))
    final_df = row_num_df.orderBy(f.col("Country").asc(), f.col("RowNum").asc())

    log.info("row_num_df schema:")
    row_num_df.printSchema()

    log.info("row_num_df:")
    row_num_df.show()
    
    log.info("final_df schema:")
    final_df.printSchema()

    log.info("final_df data:")
    final_df.show(truncate=False)
#Request 2:
    country_week_window=Window.partitionBy("Country").orderBy(f.col("WeekNumber"))
    final_df = summary_df \
    .withColumn("CumulativeInvoiceValue", f.sum("InvoiceValue").over(country_week_window)) \
.withColumn("PrevInvoiceValue", f.lag("InvoiceValue").over(country_week_window)) \
.withColumn(
    "PercentGrowth", 
    f.when(
        f.col("PrevInvoiceValue").isNotNull(),
        # THe f.round now correctly contains the math AND the number 2
        f.round(((f.col("InvoiceValue") - f.col("PrevInvoiceValue")) / f.col("PrevInvoiceValue")) * 100, 2)
    ).otherwise(None)
)
    log.info("final_df schema:")
    final_df.show(truncate=False)
    
    spark.stop()
