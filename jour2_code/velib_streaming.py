from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    LongType,
    ArrayType,
    MapType
)

# 1. Création de la session Spark
spark = (
    SparkSession.builder
    .appName("Velib-Kafka-MongoDB")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Schéma des messages JSON envoyés par Python
schema = StructType([
    StructField("station_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("capacity", IntegerType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_docks_available", IntegerType(), True),
    StructField(
        "num_bikes_available_types",
        ArrayType(MapType(StringType(), IntegerType())),
        True
    ),
    StructField("is_installed", IntegerType(), True),
    StructField("is_renting", IntegerType(), True),
    StructField("is_returning", IntegerType(), True),
    StructField("last_reported", LongType(), True),
    StructField("collected_at", StringType(), True)
])

# 3. Lecture du flux Kafka
print("Connexion à Kafka...")

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "velib-stations")
    .option("startingOffsets", "latest")
    .load()
)

# 4. Décodage des messages JSON
stations_df = (
    kafka_df
    .select(
        from_json(
            col("value").cast("string"),
            schema
        ).alias("station")
    )
    .select("station.*")
    .filter(col("station_id").isNotNull())
)

# 5. Écriture de chaque micro-lot dans MongoDB
def write_to_mongodb(batch_df, batch_id):

    if batch_df.isEmpty():
        print(f"Micro-lot {batch_id} vide.")
        return

    count = batch_df.count()

    (
        batch_df.write
        .format("mongodb")
        .mode("append")
        .option("connection.uri", "mongodb://mongodb:27017")
        .option("database", "velib")
        .option("collection", "stations")
        .save()
    )

    print(
        f"Micro-lot {batch_id} : "
        f"{count} relevés enregistrés dans MongoDB."
    )


# 6. Démarrage du traitement continu
print("Démarrage du streaming Vélib'...")

query = (
    stations_df.writeStream
    .foreachBatch(write_to_mongodb)
    .option(
        "checkpointLocation",
        "/tmp/velib-kafka-mongo-checkpoint"
    )
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
