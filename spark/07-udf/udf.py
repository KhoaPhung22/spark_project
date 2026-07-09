import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import expr
from pyspark.sql.types import StringType, BooleanType

import gender_util.gender_util as gender_util
import util.config as conf
from util.logger import Log4j

def is_large_company(emp_range):
    if not emp_range:
        return False
    return emp_range in ["500-1000","More than 1000"]

if __name__ == '__main__':
    working_dir = os.getcwd()
    print(f"working_dir: {working_dir}")

    base_dir = os.path.dirname(os.path.abspath(__file__))
    print(f"base_dir: {base_dir}")

    conf_path_file = base_dir + "/spark.conf"

    spark_conf = conf.get_spark_conf(conf_path_file)

    spark = SparkSession.builder.config(conf=spark_conf).getOrCreate()

    log = Log4j(spark)

    survey_df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv("hdfs://namenode:8020/user/spark/data/udf/survey.csv")

    log.info("survey_df schema:")
    survey_df.printSchema()

    log.info("survey_df:")
    survey_df.show()

    log.info("Catalog Entry:")
    for r in spark.catalog.listFunctions():
        if "parse_gender" in r.name:
            log.info(r)

    survey_df.withColumn("Gender", gender_util.parse_gender_udf("Gender")) \
        .select("Age", "Gender", "Country", "state", "no_employees") \
        .show()

    spark.udf.register("parse_gender_udf", gender_util.parse_gender, StringType())
    log.info("Catalog Entry:")
    for r in spark.catalog.listFunctions():
        if "parse_gender" in r.name:
            log.info(r)
        
    spark.udf.register("is_large_company_udf", is_large_company, BooleanType())
    survey_df.withColumn("Gender", expr("parse_gender_udf(Gender)")) \
        .select("Age", "Gender", "Country", "state", "no_employees") \
        .show()

    survey_df.withColumn("Gender", expr("parse_gender_udf(Gender)")) \
        .filter(expr("is_large_company_udf(no_employees)")) \
        .select("Age", "Gender", "Country", "state", "no_employees") \
        .show(truncate=False)

    spark.stop()
