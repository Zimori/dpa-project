"""Light Spark configuration for machines with ~8 GB of RAM.

Usage in a notebook (from src/):

    from spark_light import get_spark, read_kafka
    spark = get_spark("DPA-Part2")
    raw = read_kafka(spark, topic="listens")

Every value can be overridden with an environment variable
(SPARK_MASTER, SPARK_DRIVER_MEMORY, SPARK_SHUFFLE_PARTITIONS,
KAFKA_BOOTSTRAP, KAFKA_MAX_OFFSETS) to run with more resources
on a bigger machine or a Codespace without editing the code.
"""
import os

from pyspark.sql import DataFrame, SparkSession

KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"


def get_spark(app_name: str = "DPA-Part2") -> SparkSession:
    """Spark session limited to 2 cores, 2 GB driver and few shuffle partitions."""
    return (
        SparkSession.builder
        .appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config("spark.jars.packages", KAFKA_PKG)
        # all timestamps (event time, Kafka time) are handled in UTC
        .config("spark.sql.session.timeZone", "UTC")
        # keep the UI history small to save driver memory
        .config("spark.ui.retainedJobs", "50")
        .config("spark.ui.retainedStages", "50")
        .config("spark.sql.streaming.ui.retainedQueries", "10")
        .getOrCreate()
    )


def ensure_topic(topic: str, partitions: int = 3) -> None:
    """Create the Kafka topic if it does not exist yet, so that Spark can
    subscribe before the producer has sent anything (otherwise the query
    fails with UnknownTopicOrPartitionException)."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")})
    if topic in admin.list_topics(timeout=10).topics:
        return
    futures = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
    try:
        futures[topic].result(timeout=15)
        print(f"Kafka topic '{topic}' created ({partitions} partitions)")
    except Exception as e:                     # created meanwhile by someone else: fine
        if "TOPIC_ALREADY_EXISTS" not in str(e):
            raise


def read_kafka(spark: SparkSession, topic: str = "listens",
               starting_offsets: str = "earliest", max_offsets: int = None) -> DataFrame:
    """Kafka source that reads at most `max_offsets` (default KAFKA_MAX_OFFSETS=1000)
    messages per micro-batch. The topic is created first if needed."""
    ensure_topic(topic)
    if max_offsets is None:
        max_offsets = int(os.getenv("KAFKA_MAX_OFFSETS", "1000"))
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("maxOffsetsPerTrigger", max_offsets)
        .option("failOnDataLoss", "false")   # topic may be recreated between experiments
        .load()
    )
