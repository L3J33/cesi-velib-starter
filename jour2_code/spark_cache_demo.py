
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from time import time, sleep

# 1. Création de la session Spark
spark = (
    SparkSession.builder
    .appName("Spark-Cache-Demo")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Lecture du CSV
df = spark.read.csv(
    "/opt/spark/work-dir/ventes.csv",
    header=True,
    inferSchema=True
)

# 3. Agrandir le jeu de données pour mieux observer le cache
ventes = (
    df.crossJoin(spark.range(10000))
    .drop("id")
    .withColumnRenamed("id", "numero")
)

# 4. Filtrer les ventes positives
propres = ventes.filter(F.col("montant") > 0)

# 5. Demander la mise en cache
propres.cache()

print("\n=== CACHE DEMANDE ===")
print("Storage Level :", propres.storageLevel)

# 6. Première action : calcul et remplissage du cache
debut = time()
nombre = propres.count()
temps_cache = time() - debut

print("\n=== PREMIER CALCUL ===")
print("Nombre de lignes :", nombre)
print("Temps :", round(temps_cache, 3), "secondes")

# 7. Deuxième action : réutilisation du cache
debut = time()

propres.groupBy("ville").count().show()

temps_reutilisation = time() - debut

print("\n=== REUTILISATION DU CACHE ===")
print("Temps :", round(temps_reutilisation, 3), "secondes")

# 8. Laisser le temps d'observer Spark UI
print("\nLe cache est maintenant matérialisé.")
print("Consultez l'onglet Storage de Spark UI.")
print("Le programme attend 60 secondes...")

sleep(60)

# 9. Libérer le cache
propres.unpersist()

print("\n=== CACHE LIBERE ===")

sleep(5)

spark.stop()
