import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as f
from pyspark.sql.functions import col

import util.config as conf
from util.logger import Log4j

if __name__ == '__main__':
    working_dir = os.getcwd()
    print("working_dir: " + working_dir)

    base_dir = os.path.dirname(os.path.abspath(__file__))
    print(f"base_dir: {base_dir}")

    conf_path_file = base_dir + "/spark.conf"

    spark_conf = conf.get_spark_conf(conf_path_file)
    spark = SparkSession \
        .builder \
        .config(conf=spark_conf) \
        .getOrCreate()

    log = Log4j(spark)

    survey_df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv(path="hdfs://namenode:8020/user/spark/data/dataframe-api/survey.csv")

    log.info("survey_df schema: ")
    survey_df.printSchema()
#Male <40 years old
    count_df = survey_df \
        .filter((col("Age") < 40) & (f.lower(f.trim(col("Gender"))).isin('male', 'man', 'm'))) \
        .groupBy("Country") \
        .agg(f.count("*").alias("count")) \
        .orderBy(col("count").asc(), col("Country"))

    log.info("count_df: ")
    count_df.show()
#Male and female count by country
    count_gender_df= survey_df \
        .select(col("Country"),
                f.when(f.lower(f.trim(col("Gender"))).isin('male', 'man', 'm'), 1).otherwise(0).alias('num_male'),
                f.when(f.lower(f.trim(col("Gender"))).isin('female', 'woman', 'w'), 1).otherwise(0).alias('num_female')) \
        .groupBy("Country") \
        .agg(f.sum("num_male").alias("num_male"), f.sum("num_female").alias("num_female")) \
        .orderBy("Country")
    log.info("count_gender_df: ")
    count_gender_df.show()#Male <40 years old
    count_df = survey_df \
        .filter((col("Age") < 40) & (f.lower(f.trim(col("Gender"))).isin('male', 'man', 'm'))) \
        .groupBy("Country") \
        .agg(f.count("*").alias("count")) \
        .orderBy(col("count").asc(), col("Country"))

    log.info("count_df: ")
    count_df.show()
#Male and female count by country
    count_gender_df= survey_df \
        .select(col("Country"),
                f.when(f.lower(f.trim(col("Gender"))).isin('male', 'man', 'm'), 1).otherwise(0).alias('num_male'),
                f.when(f.lower(f.trim(col("Gender"))).isin('female', 'woman', 'w'), 1).otherwise(0).alias('num_female')) \
        .groupBy("Country") \
        .agg(f.sum("num_male").alias("num_male"), f.sum("num_female").alias("num_female")) \
        .orderBy("Country")
    log.info("count_gender_df: ")
    count_gender_df.show()
    spark.stop()
