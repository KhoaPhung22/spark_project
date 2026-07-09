def inspect_kafka_topic(spark, kafka_conf):
    print("Inspecting Kafka topic contents before starting the stream...")
    sample_df = spark.read.format("kafka").options(**kafka_conf).load()
    sample_df = sample_df.selectExpr(
        "CAST(key AS STRING) AS key",
        "CAST(value AS STRING) AS value"
    )
    sample_rows = sample_df.limit(5).collect()
    if not sample_rows:
        print("No messages were found in the configured Kafka topic during the preview.")
        return []
    print(f"Kafka preview row count: {len(sample_rows)}")
    for index, row in enumerate(sample_rows, start=1):
        print(f"Kafka sample {index}: key={row.key} value={row.value}")
    return sample_rows