import os
from pyspark.sql.types import ArrayType, StructType, StructField, StringType, LongType

# Database configuration
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "postgres")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "UnigapPostgres@123")

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "46.202.167.130:9094")
KAFKA_SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
KAFKA_SASL_MECHANISM = os.getenv("KAFKA_SASL_MECHANISM", "PLAIN")
KAFKA_SASL_JAAS_CONFIG = os.getenv(
    "KAFKA_SASL_JAAS_CONFIG",
    'org.apache.kafka.common.security.plain.PlainLoginModule required username="kafka" password="UnigapKafka@2024";'
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "product_view")
KAFKA_STARTING_OFFSETS = os.getenv("KAFKA_STARTING_OFFSETS", "earliest")
KAFKA_FAIL_ON_DATA_LOSS = os.getenv("KAFKA_FAIL_ON_DATA_LOSS", "false")

# Spark trigger settings
SPARK_TRIGGER_INTERVAL = os.getenv("SPARK_TRIGGER_INTERVAL", "30 seconds")
TRIGGER_MODE = os.getenv("TRIGGER_MODE", "availableNow")   # or "processingTime"

def get_jdbc_url():
    return f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"

def get_jdbc_properties():
    return {
        "url": get_jdbc_url(),
        "user": POSTGRES_USER,
        "password": POSTGRES_PASSWORD,
        "driver": "org.postgresql.Driver",
    }

def get_kafka_conf():
    return {
        "kafka.bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "kafka.security.protocol": KAFKA_SECURITY_PROTOCOL,
        "kafka.sasl.mechanism":    KAFKA_SASL_MECHANISM,
        "kafka.sasl.jaas.config":  KAFKA_SASL_JAAS_CONFIG,
        "subscribe":               KAFKA_TOPIC,
        "startingOffsets":         KAFKA_STARTING_OFFSETS,
        "failOnDataLoss":          KAFKA_FAIL_ON_DATA_LOSS,
    }

# JSON schema for Kafka messages
json_schema = StructType([
    StructField("id",          StringType(), True),
    StructField("api_version", StringType(), True),
    StructField("collection",  StringType(), True),
    StructField("current_url", StringType(), True),
    StructField("device_id",   StringType(), True),
    StructField("email",       StringType(), True),
    StructField("ip",          StringType(), True),
    StructField("local_time",  StringType(), True),
    StructField("option", ArrayType(
        StructType([
            StructField("option_id",    StringType(), True),
            StructField("option_label", StringType(), True),
            StructField("value_id",     StringType(), True),
            StructField("value_label",  StringType(), True)
        ])
    ), True),
    StructField("product_id",   StringType(), True),
    StructField("referrer_url", StringType(), True),
    StructField("store_id",     StringType(), True),
    StructField("time_stamp",   LongType(),   True),
    StructField("user_agent",   StringType(), True),
])