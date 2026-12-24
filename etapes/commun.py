"""Réglages et petites fonctions utilisés par toutes les étapes."""
import os

import psycopg2
from pyspark.sql import SparkSession

MOIS_HISTORIQUE = os.environ.get("MOIS_HISTORIQUE", "2021-05,2021-06").split(",")
MOIS_FLUX = os.environ.get("MOIS_FLUX", "2021-07")
CONSERVATION_JOURS = int(os.environ.get("CONSERVATION_JOURS", "30"))

SOURCES = "/data/sources"
MODELE = "/data/modele"


def table(couche, nom):
    """Chemin d'une table Delta, par exemple table("silver", "courses")."""
    return f"/data/lac/{couche}/{nom}"


def creer_spark(nom, memoire="3g"):
    return (
        SparkSession.builder.appName(nom)
        .master("local[*]")
        .config("spark.driver.memory", memoire)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        # Nos tables sont petites : inutile de découper leur journal en 50 morceaux
        .config("spark.databricks.delta.snapshotPartitions", "2")
        # Active Delta Lake
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def publier(df, nom):
    """Copie une table de résultats dans PostgreSQL pour les tableaux de bord."""
    (
        df.write.format("jdbc")
        .option("url", "jdbc:postgresql://postgres:5432/decisionnel")
        .option("driver", "org.postgresql.Driver")
        .option("dbtable", f"restitution.{nom}")
        .option("user", "pipeline")
        .option("password", os.environ["MDP_PIPELINE"])
        .option("truncate", "true")
        .mode("overwrite")
        .save()
    )


def connexion(base, utilisateur, mot_de_passe):
    return psycopg2.connect(host="postgres", dbname=base, user=utilisateur, password=mot_de_passe)
