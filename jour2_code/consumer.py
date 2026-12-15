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
    .appName("Velib-Kafka-Consumer")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Définition du schéma JSON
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

# 3. Lecture du topic Kafka
print("Connexion à Kafka...")

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "velib-stations")
    .option("startingOffsets", "latest")
    .load()
)

# 4. Conversion des messages JSON en DataFrame
stations_df = (
    kafka_df
    .select(
        from_json(
            col("value").cast("string"),
            schema
        ).alias("station")
    )
    .select("station.*")
)

# 5. Affichage du DataFrame dans le terminal
query = (
    stations_df.writeStream
    .outputMode("append")
    .format("console")
    .option("truncate", "false")
    .option("numRows", 10)
    .trigger(processingTime="10 seconds")
    .start()
)

print("Streaming Kafka -> Spark DataFrame démarré.")

query.awaitTermination()
