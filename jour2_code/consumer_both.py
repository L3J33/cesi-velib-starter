#!/usr/bin/env python3
"""Joint 'velib-station-information' et 'velib-station-status' sur station_id avec Spark."""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr, from_json
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# Reprend les mêmes valeurs que producer.py
KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
TOPIC_INFO = "velib-station-information"
TOPIC_STATUS = "velib-station-status"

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

bike_type_item_schema = StructType([
    StructField("mechanical", IntegerType(), True),
    StructField("ebike", IntegerType(), True),
])

station_status_schema = StructType([
    StructField("station_id", LongType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_docks_available", IntegerType(), True),
    StructField("is_renting", IntegerType(), True),
    StructField("is_returning", IntegerType(), True),
    StructField("last_reported", LongType(), True),
    StructField("num_bikes_available_types", ArrayType(bike_type_item_schema), True),
])

envelope_status_schema = StructType([
    StructField("source", StringType(), True),
    StructField("ingested_at", StringType(), True),
    StructField("feed_last_updated", LongType(), True),
    StructField("station", station_status_schema, True),
])


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("VelibSparkInfoAndStatus")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 1. Lecture du flux station_information
    info_raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC_INFO)
        .option("startingOffsets", "earliest")
        .load()
    )

    info_df = (
        info_raw
        .selectExpr("CAST(value AS STRING) AS json_value")
        .select(from_json(col("json_value"), envelope_info_schema).alias("payload"))
        .select(
            col("payload.station.station_id").alias("info_station_id"),
            col("payload.station.name").alias("station_name"),
            col("payload.station.capacity").alias("capacity"),
            col("payload.station.lat").alias("lat"),
            col("payload.station.lon").alias("lon"),
            col("payload.ingested_at").cast("timestamp").alias("info_ingested_at"),
        )
        .filter(col("info_station_id").isNotNull())
        .withWatermark("info_ingested_at", "10 minutes")
    )

    # 2. Lecture du flux station_status
    status_raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC_STATUS)
        .option("startingOffsets", "earliest")
        .load()
    )

    status_df = (
        status_raw
        .selectExpr("CAST(value AS STRING) AS json_value")
        .select(from_json(col("json_value"), envelope_status_schema).alias("payload"))
        .select(
            col("payload.station.station_id").alias("status_station_id"),
            col("payload.station.num_bikes_available").alias("num_bikes_available"),
            col("payload.station.num_docks_available").alias("num_docks_available"),
            col("payload.station.is_renting").alias("is_renting"),
            col("payload.station.is_returning").alias("is_returning"),
            col("payload.station.last_reported").alias("last_reported"),
            col("payload.station.num_bikes_available_types").alias("bike_types"),
            col("payload.ingested_at").cast("timestamp").alias("status_ingested_at"),
        )
        .filter(col("status_station_id").isNotNull())
        .withWatermark("status_ingested_at", "10 minutes")
    )

    # 3. Jointure stream-stream sur station_id avec fenêtre de temps
    joined_df = (
        status_df.alias("st")
        .join(
            info_df.alias("inf"),
            expr("""
                st.status_station_id = inf.info_station_id
                AND inf.info_ingested_at >= st.status_ingested_at - interval 10 minutes
                AND inf.info_ingested_at <= st.status_ingested_at + interval 10 minutes
            """),
            how="leftOuter",
        )
        .select(
            col("inf.lat").alias("lat"),
            col("inf.lon").alias("lon"),
            col("st.status_station_id").alias("station_id"),
            col("inf.station_name").alias("name"),
            col("st.num_bikes_available").alias("bikes_available"),
            col("st.num_docks_available").alias("docks_available"),
            col("inf.capacity").alias("capacity"),
            col("st.is_renting").alias("is_renting"),
            col("st.is_returning").alias("is_returning"),
            col("st.status_ingested_at").alias("status_ingested_at"),
        )
    )

    MONGO_URI = "mongodb://mongodb:27017/"

    def write_to_mongo(batch_df, batch_id):
        if batch_df.rdd.isEmpty():
            return
        (
            batch_df.write.format("mongodb")
            .mode("append")
            .option("spark.mongodb.write.connection.uri", MONGO_URI)
            .option("spark.mongodb.write.database", "velib")
            .option("spark.mongodb.write.collection", "stations")
            .save()
        )

    query = (
        joined_df.writeStream.outputMode("append")
        .foreachBatch(write_to_mongo)
        .option("checkpointLocation", "/tmp/chk-velib-stations")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()