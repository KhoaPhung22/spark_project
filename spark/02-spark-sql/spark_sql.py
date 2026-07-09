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

    surveyDf = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv(path="hdfs://namenode:8020/user/spark/data/spark-sql/survey.csv")

    log.info("survey df schema: ")
    surveyDf.printSchema()

    surveyDf.createOrReplaceTempView("survey_view")
    countDf = spark.sql(
        """
        select Country, count(1) as count 
        from survey_view 
        WHERE Age < 40 AND (lower(Gender) = 'male' OR lower(Gender) = 'm')
        group by Country 
        order by count(1) desc
        """)

    log.info("countDf: ")
    countDf.show()

    genderDf = surveyDf \
        .select(col('Gender'),
                col('Country'),
                f.when(f.lower(f.trim(col('Gender'))).isin('male','man','m'), 1).otherwise(0).alias('num_male'),
                f.when(f.lower(f.trim(col('Gender'))).isin('female','woman','f'), 1).otherwise(0).alias('num_female'))

    genderDf.show()

    aggDf = genderDf \
        .groupBy('Country') \
        .agg(f.sum('num_male').alias('num_male'),
             f.sum('num_female').alias('num_female')) \
        .orderBy('Country')

    aggDf.show()
# # List of the country has male <40
#     surveyDf.createOrReplaceTempView("survey_view")
#     count_maleDf = spark.sql(
#     """
#         select Country, count(*) as count
#         FROM survey_view
#         WHERE Age < 40 AND (lower(Gender) = 'male' OR lower(Gender) = 'm')
#         GROUP BY Country
#         ORDER BY count DESC
#     """)
#     log.info("count_maleDf: ")
#     count_maleDf.show()
    spark.stop()
