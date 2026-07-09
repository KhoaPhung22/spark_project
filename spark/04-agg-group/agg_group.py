import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as f
from pyspark.sql.functions import col

import util.config as conf
from util.logger import Log4j

if __name__ == '__main__':
    working_dir = os.getcwd()
    print(f"working_dir: {working_dir}")

    base_dir = os.path.dirname(os.path.abspath(__file__))
    print(f"base_dir: {base_dir}")

    conf_path_file = base_dir + "/spark.conf"

    spark_conf = conf.get_spark_conf(conf_path_file)

    spark = SparkSession \
        .builder \
        .config(conf=spark_conf) \
        .getOrCreate()

    log = Log4j(spark)

    invoice_df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv(path="hdfs://namenode:8020/user/spark/data/agg-group/invoices.csv")

    log.info("invoice_df schema:")
    invoice_df.printSchema()

    num_records = f.count("*").alias("num_records")
    total_quantity = f.sum("Quantity").alias("total_quantity")
    avg_price = f.avg("UnitPrice").alias("avg_price")
    num_invoices = f.count_distinct('InvoiceNo').alias("num_invoices")
    invoice_value = f.round(f.sum(col("Quantity") * col("UnitPrice")), 2).alias("invoice_value")

    agg_df = invoice_df.select(
        num_records,
        total_quantity,
        avg_price,
        num_invoices,
        invoice_value)

    log.info("agg_df:")
    agg_df.show()

    invoice_df = invoice_df.withColumn(
        "Year",
        f.year(f.to_timestamp(col("InvoiceDate"), "dd-MM-yyyy H.mm")))

    group_df = invoice_df \
        .groupBy("Country", "Year") \
        .agg(
            f.count_distinct("InvoiceNo").alias("num_invoices"),
            f.sum("Quantity").alias("total_quantity"),
            f.sum(col("Quantity") * col("UnitPrice")).alias("invoice_value")) \
        .orderBy(col("Country").asc(), col("Year").asc())

    log.info("group_df:")
    group_df.show()

    top10_df=invoice_df \
        .filter(col("Year") == 2010)\
        .groupBy("CustomerID")\
        .agg(f.sum(col("Quantity") * col("UnitPrice")).alias("invoice_value"))\
        .orderBy(col("invoice_value").desc(), col("CustomerID").isNotNull().asc())\
        .limit(10)

    log.info("top10_df:")
    top10_df.show()

    spark.stop()
