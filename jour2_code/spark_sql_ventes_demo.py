
from pyspark.sql import SparkSession

# --------------------------------------------------
# 1. Création de la session Spark
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("Spark-SQL-Ventes-Demo")
    .master("local[*]")
    .getOrCreate()
)

# --------------------------------------------------
# 2. Lecture du fichier CSV
# --------------------------------------------------

df = spark.read.csv(
    "ventes.csv",
    header=True,
    inferSchema=True
)

print("Schéma du DataFrame :")
df.printSchema()

print("Aperçu des données :")
df.show()

# --------------------------------------------------
# 3. Création d'une vue temporaire SQL
# --------------------------------------------------

df.createOrReplaceTempView("ventes")

# --------------------------------------------------
# 4. Exécution de la requête SQL
# --------------------------------------------------

resultat = spark.sql("""
    SELECT
        ville,
        SUM(montant) AS ca
    FROM ventes
    WHERE montant > 0
    GROUP BY ville
    ORDER BY ca DESC
""")

# --------------------------------------------------
# 5. Affichage des résultats
# --------------------------------------------------

print("Chiffre d'affaires par ville :")
resultat.show()

# --------------------------------------------------
# 6. Analyse du plan d'exécution
# --------------------------------------------------

print("Plan d'exécution Spark :")
resultat.explain(True)

# --------------------------------------------------
# 7. Arrêt de Spark
# --------------------------------------------------

spark.stop()
