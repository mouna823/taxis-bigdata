"""La logique métier, écrite UNE SEULE FOIS.

Le chemin batch (silver.py) et le chemin temps réel (temps_reel.py) appellent
tous les deux ces fonctions. C'est notre réponse au principal risque de
l'architecture Lambda : avoir deux codes différents pour le même calcul.
"""
from functools import reduce

from pyspark.sql import functions as F

# Règles de qualité : colonne -> (minimum, maximum) autorisés.
# Great Expectations les contrôle et Silver écarte les lignes qui les violent.
REGLES = {
    "distance_km": (0.1, 150),
    "duree_min": (1, 240),
    "montant": (1, 1000),
    "zone_depart": (1, 263),      # 264 et 265 signifient "zone inconnue"
    "zone_arrivee": (1, 263),
    "dans_le_mois": (1, 1),       # la date du trajet correspond au mois annoncé
}


def normaliser(brut, mois):
    """Transforme les colonnes d'origine en colonnes propres, typées et en français."""
    debut = F.col("tpep_pickup_datetime").cast("timestamp")
    fin = F.col("tpep_dropoff_datetime").cast("timestamp")
    quart_heure = F.timestamp_seconds(F.floor(debut.cast("long") / 900) * 900)

    return brut.select(
        # Identifiant calculé : deux lignes identiques ont le même, ce qui permet de dédoublonner.
        F.xxhash64(
            debut, fin,
            F.col("vendorid").cast("int"),
            F.col("pulocationid").cast("int"),
            F.col("dolocationid").cast("int"),
            F.col("trip_distance").cast("double"),
            F.col("total_amount").cast("double"),
        ).alias("course_id"),
        F.lit(mois).alias("mois"),
        F.date_trunc("hour", debut).alias("heure"),
        quart_heure.alias("debut"),          # RGPD : l'heure exacte n'est pas gardée
        F.col("pulocationid").cast("int").alias("zone_depart"),
        F.col("dolocationid").cast("int").alias("zone_arrivee"),
        F.round(F.col("trip_distance").cast("double") * 1.609, 2).alias("distance_km"),
        F.round((fin.cast("long") - debut.cast("long")) / 60, 1).alias("duree_min"),
        F.col("total_amount").cast("double").alias("montant"),
        (F.date_format(debut, "yyyy-MM") == mois).cast("int").alias("dans_le_mois"),
    )


def est_valide():
    """Vrai si la ligne respecte toutes les règles de qualité."""
    conditions = [F.col(c).between(mini, maxi) for c, (mini, maxi) in REGLES.items()]
    toutes = reduce(lambda a, b: a & b, conditions)
    return F.coalesce(toutes, F.lit(False))   # une valeur absente rend la ligne invalide


def masquer_petits_nombres(df):
    """RGPD : une recette calculée sur moins de 5 trajets pourrait révéler celui d'une personne."""
    for colonne in ("recette", "recette_par_course"):
        if colonne in df.columns:
            df = df.withColumn(colonne, F.when(F.col("nb_courses") >= 5, F.col(colonne)))
    return df


def lire_message_cdc(bronze_flux):
    """Extrait le trajet du message JSON envoyé par Debezium."""
    champs = (
        "vendorid int, tpep_pickup_datetime bigint, tpep_dropoff_datetime bigint, "
        "pulocationid int, dolocationid int, trip_distance double, total_amount double"
    )
    message = F.from_json("message", f"after struct<{champs}>")
    return (
        bronze_flux.select(message.alias("m")).select("m.after.*")
        .withColumn("tpep_pickup_datetime", F.timestamp_millis("tpep_pickup_datetime"))
        .withColumn("tpep_dropoff_datetime", F.timestamp_millis("tpep_dropoff_datetime"))
    )
