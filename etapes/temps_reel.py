"""CHEMIN TEMPS RÉEL : Kafka -> Bronze -> demande par zone et par heure (Gold).

Ce programme tourne en continu. Il utilise les mêmes transformations que le batch.
"""
import os

from delta.tables import DeltaTable
from psycopg2.extras import execute_values
from pyspark.sql import functions as F

from commun import MOIS_FLUX, connexion, creer_spark, table
from transformations import est_valide, lire_message_cdc, masquer_petits_nombres, normaliser

BRONZE = table("bronze", "courses_flux")
VITESSE = table("gold", "demande_vitesse")
REPRISE = "/data/reprise"   # Spark y note où il en est, pour reprendre après une panne

spark = creer_spark("temps-reel", memoire="1g")
spark.sparkContext.setLogLevel("WARN")

# Les deux tables sont créées vides au premier démarrage.
spark.sql(f"""CREATE TABLE IF NOT EXISTS delta.`{BRONZE}` (
    message STRING, source STRING, partition INT, position BIGINT,
    date_kafka TIMESTAMP, date_ingestion TIMESTAMP, jour DATE) USING delta PARTITIONED BY (jour)""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS delta.`{VITESSE}` (
    heure TIMESTAMP, zone INT, nb_courses BIGINT, recette DOUBLE) USING delta""")


def enregistrer_demande(lot, numero):
    """Met à jour Gold et PostgreSQL avec les compteurs qui viennent de changer."""
    lot = lot.persist()
    (
        DeltaTable.forPath(spark, VITESSE).alias("ancien")
        .merge(lot.alias("nouveau"), "ancien.heure = nouveau.heure AND ancien.zone = nouveau.zone")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    )
    lignes = [tuple(ligne) for ligne in masquer_petits_nombres(lot).collect()]
    if lignes:
        with connexion("decisionnel", "pipeline", os.environ["MDP_PIPELINE"]) as base:
            execute_values(
                base.cursor(),
                "INSERT INTO restitution.demande_vitesse (heure, zone, nb_courses, recette) VALUES %s "
                "ON CONFLICT (heure, zone) DO UPDATE "
                "SET nb_courses = excluded.nb_courses, recette = excluded.recette",
                lignes,
            )
    lot.unpersist()


# Étape 1 : copier les messages Kafka dans Bronze, sans les modifier.
vers_bronze = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "taxis.public.courses")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 50000)
    .load()
    .select(
        F.col("value").cast("string").alias("message"),
        F.col("topic").alias("source"),
        "partition",
        F.col("offset").alias("position"),
        F.col("timestamp").alias("date_kafka"),
        F.current_timestamp().alias("date_ingestion"),
        F.current_date().alias("jour"),
    )
    .writeStream.format("delta")
    .option("checkpointLocation", f"{REPRISE}/bronze")
    .trigger(processingTime="5 seconds")
    .start(BRONZE)
)

# Étape 2 : compter les trajets valides par zone et par heure.
flux = spark.readStream.format("delta").option("skipChangeCommits", "true").load(BRONZE)
vers_gold = (
    normaliser(lire_message_cdc(flux), MOIS_FLUX)
    .where(est_valide())
    .withWatermark("heure", "6 hours")   # un trajet peut être annoncé jusqu'à 6 h plus tard
    .groupBy("heure", F.col("zone_depart").alias("zone"))
    .agg(F.count("*").alias("nb_courses"), F.sum("montant").alias("recette"))
    .writeStream.outputMode("update")
    .option("checkpointLocation", f"{REPRISE}/vitesse")
    .trigger(processingTime="5 seconds")
    .foreachBatch(enregistrer_demande)
    .start()
)

# Étape 3 : noter régulièrement la santé du flux pour Grafana.
dernier_lot = None
while vers_bronze.isActive and vers_gold.isActive:
    spark.streams.awaitAnyTermination(5)
    etat = vers_gold.lastProgress
    if etat and etat["batchId"] != dernier_lot:
        dernier_lot = etat["batchId"]
        with connexion("decisionnel", "pipeline", os.environ["MDP_PIPELINE"]) as base:
            base.cursor().execute(
                "INSERT INTO restitution.suivi_flux (lignes_recues, lignes_par_seconde, duree_lot_s) "
                "VALUES (%s, %s, %s)",
                (etat["numInputRows"], etat.get("inputRowsPerSecond", 0),
                 etat["durationMs"].get("triggerExecution", 0) / 1000),
            )

raise SystemExit("Une des deux requêtes s'est arrêtée : Docker va relancer le service.")
