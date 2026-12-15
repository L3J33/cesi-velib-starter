#!/usr/bin/env python3
"""Consomme le topic Kafka 'velib-station-information' avec Spark Structured Streaming."""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

# Reprend les mêmes valeurs que producer.py
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_INFO = "velib-station-information"

# Schéma correspondant au payload JSON envoyé par publish_stations()
station_info_schema = StructType([
    StructField("station_id", LongType(), True),
    StructField("name", StringType(), True),
    StructField("lat", DoubleType(), True),
    StructField("lon", DoubleType(), True),
    StructField("capacity", IntegerType(), True),
])

envelope_info_schema = StructType([
    StructField("source", StringType(), True),
    StructField("ingested_at", StringType(), True),
    StructField("feed_last_updated", LongType(), True),
    StructField("station", station_info_schema, True),
])


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("VelibSparkStationInformation")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC_INFO)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed_df = (
        raw_df
        .selectExpr("CAST(key AS STRING) AS kafka_key", "CAST(value AS STRING) AS json_value")
        .select(from_json(col("json_value"), envelope_info_schema).alias("payload"))
        .select(
            col("payload.source").alias("source"),
            col("payload.ingested_at").alias("ingested_at"),
            col("payload.feed_last_updated").alias("feed_last_updated"),
            col("payload.station.station_id").alias("station_id"),
            col("payload.station.name").alias("name"),
            col("payload.station.lat").alias("lat"),
            col("payload.station.lon").alias("lon"),
            col("payload.station.capacity").alias("capacity"),
        )
        .filter(col("station_id").isNotNull())
    )

    query = (
        parsed_df.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()