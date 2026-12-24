"""CHEMIN BATCH, étape 3 : produire les tables métier et réconcilier batch et temps réel."""
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from commun import SOURCES, creer_spark, publier, table
from transformations import masquer_petits_nombres

spark = creer_spark("gold")


def enregistrer(df, nom):
    """Écrit une table Gold et renvoie sa version enregistrée."""
    chemin = table("gold", nom)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(chemin)
    return spark.read.format("delta").load(chemin)


# --- 1. Vue batch : le nombre exact de courses par zone et par heure -----------------
courses = spark.read.format("delta").load(table("silver", "courses"))
zones = (
    spark.read.option("header", True).csv(f"{SOURCES}/zones.csv")
    .select(F.col("LocationID").cast("int").alias("zone"),
            F.col("Zone").alias("nom_zone"), F.col("Borough").alias("arrondissement"))
    .where("zone <= 263")
)
publier(zones, "zones")

demande_batch = enregistrer(
    courses.groupBy("heure", F.col("zone_depart").alias("zone")).agg(
        F.count("*").alias("nb_courses"),
        F.sum("montant").alias("recette"),
        F.avg("distance_km").alias("distance_moyenne"),
        F.avg("duree_min").alias("duree_moyenne"),
    ),
    "demande_batch",
)

# --- 2. Réconciliation Lambda ----------------------------------------------------------
# Le batch fait foi pour les heures terminées. Une heure est considérée comme terminée
# 5 h après son début, car un trajet dure au maximum 4 h. Le temps réel couvre la suite.
demande_vitesse = spark.read.format("delta").load(table("gold", "demande_vitesse"))
limite = demande_batch.agg(F.max("heure") - F.expr("INTERVAL 5 HOURS")).first()[0]
print("Batch jusqu'à", limite, "puis temps réel")

demande = enregistrer(
    demande_batch.where(F.col("heure") <= limite)
    .select("heure", "zone", "nb_courses", "recette", F.lit("batch").alias("chemin"))
    .unionByName(
        demande_vitesse.where(F.col("heure") > limite)
        .select("heure", "zone", "nb_courses", "recette", F.lit("temps réel").alias("chemin"))
    ),
    "demande",
)

# Sur les heures couvertes par les deux chemins, les résultats doivent être identiques.
par_heure_batch = (
    courses.where("origine = 'flux'").where(F.col("heure") <= limite)
    .groupBy("heure").agg(F.count("*").alias("nb_batch"))
)
par_heure_vitesse = demande_vitesse.groupBy("heure").agg(F.sum("nb_courses").alias("nb_temps_reel"))
reconciliation = enregistrer(
    par_heure_batch.join(par_heure_vitesse, "heure", "left").fillna(0)
    .withColumn("ecart", F.col("nb_temps_reel") - F.col("nb_batch")),
    "reconciliation",
)
publier(reconciliation, "reconciliation")

publier(masquer_petits_nombres(demande), "demande")

# --- 3. Cube analytique avec Spark SQL ---------------------------------------------------
demande.createOrReplaceTempView("demande")
zones.createOrReplaceTempView("zones")
cube = enregistrer(
    spark.sql("""
        SELECT
            IF(GROUPING(arrondissement) = 1, 'TOUS', arrondissement) AS arrondissement,
            IF(GROUPING(jour) = 1, 0, jour)                          AS jour,   -- 1 = lundi, 0 = tous
            IF(GROUPING(heure_jour) = 1, -1, heure_jour)             AS heure_jour, -- -1 = toutes
            SUM(nb_courses)                                          AS nb_courses,
            SUM(recette)                                             AS recette,
            SUM(recette) / SUM(nb_courses)                           AS recette_par_course
        FROM (
            SELECT z.arrondissement, WEEKDAY(d.heure) + 1 AS jour, HOUR(d.heure) AS heure_jour,
                   d.nb_courses, d.recette
            FROM demande d JOIN zones z ON d.zone = z.zone
        )
        GROUP BY CUBE (arrondissement, jour, heure_jour)
    """),
    "cube",
)
publier(masquer_petits_nombres(cube), "cube")

# --- 4. Variables pour le modèle : une ligne par zone et par heure ----------------------
# On prévoit les 24 prochaines heures. Le modèle ne reçoit donc que des informations
# connues au moins 24 h à l'avance.
en_cours = demande.agg(F.max("heure")).first()[0]   # l'heure en cours, encore incomplète
calendrier = demande.agg(F.min("heure").alias("debut")).select(
    F.explode(F.sequence("debut", F.lit(en_cours) + F.expr("INTERVAL 24 HOURS"), F.expr("INTERVAL 1 HOUR")))
    .alias("heure")
)
grille = calendrier.crossJoin(zones.select("zone")).join(
    demande.select("heure", "zone", "nb_courses"), ["heure", "zone"], "left"
)
passe = Window.partitionBy("zone").orderBy("heure")
variables = enregistrer(
    grille
    # Une heure passée sans course vaut 0. Une heure à prévoir reste vide.
    .withColumn("nb_courses", F.when(F.col("heure") < en_cours, F.coalesce("nb_courses", F.lit(0))))
    .withColumn("heure_jour", F.hour("heure"))
    .withColumn("jour", F.weekday("heure") + 1)
    .withColumn("week_end", (F.col("jour") >= 6).cast("int"))
    .withColumn("il_y_a_24h", F.lag("nb_courses", 24).over(passe))
    .withColumn("il_y_a_48h", F.lag("nb_courses", 48).over(passe))
    .withColumn("il_y_a_7j", F.lag("nb_courses", 168).over(passe))
    .withColumn("il_y_a_14j", F.lag("nb_courses", 336).over(passe))
    .withColumn("il_y_a_21j", F.lag("nb_courses", 504).over(passe))
    .withColumn("habitude", F.expr("(il_y_a_7j + il_y_a_14j + il_y_a_21j) / 3"))
    .withColumn("moyenne_7j", F.avg("nb_courses").over(passe.rowsBetween(-191, -24)))
    .where("il_y_a_24h IS NOT NULL AND il_y_a_21j IS NOT NULL"),
    "variables",
)
print("Gold terminé :", demande.count(), "lignes de demande,", variables.count(), "lignes pour le modèle")
