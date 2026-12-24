"""CHEMIN BATCH, étape 1 : copier les fichiers mensuels dans Bronze, sans rien corriger."""
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from commun import MOIS_HISTORIQUE, SOURCES, creer_spark, table

BRONZE = table("bronze", "courses_fichiers")

spark = creer_spark("bronze")

deja_charges = []
if DeltaTable.isDeltaTable(spark, BRONZE):
    deja_charges = [ligne.mois for ligne in spark.read.format("delta").load(BRONZE).select("mois").distinct().collect()]

for mois in MOIS_HISTORIQUE:
    if mois in deja_charges:
        print(mois, ": déjà dans Bronze")
        continue
    fichier = f"{SOURCES}/courses_{mois}.parquet"
    brut = spark.read.parquet(fichier)
    # Tout est gardé en texte : le type des colonnes change parfois d'un mois à l'autre.
    texte = brut.select([F.col(c).cast("string").alias(c.lower()) for c in brut.columns])
    (
        texte.withColumn("mois", F.lit(mois))
        .withColumn("source", F.lit(fichier))
        .withColumn("date_ingestion", F.current_timestamp())
        .write.format("delta").mode("append").partitionBy("mois")
        .option("mergeSchema", "true").save(BRONZE)
    )
    print(mois, ": chargé dans Bronze")
