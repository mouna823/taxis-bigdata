"""CHEMIN BATCH, étape 2 : contrôler, nettoyer et dédoublonner les trajets.

Great Expectations contrôle les données à l'entrée. Si trop de lignes sont
mauvaises, l'étape échoue et le pipeline s'arrête. Sinon, les lignes invalides
vont en quarantaine et les autres dans Silver.
"""
from datetime import datetime

import great_expectations as gx
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from commun import MOIS_FLUX, creer_spark, publier, table
from transformations import REGLES, est_valide, lire_message_cdc, normaliser

SEUIL = 0.85   # au moins 85 % des lignes doivent respecter chaque règle
SILVER = table("silver", "courses")
QUARANTAINE = table("silver", "quarantaine")

spark = creer_spark("silver")


def controler_qualite(df, lot):
    """Contrôle les données avec Great Expectations et renvoie une ligne par règle."""
    contexte = gx.get_context(mode="ephemeral")
    contexte.variables.progress_bars = gx.data_context.types.base.ProgressBarsConfig(globally=False)
    suite = gx.ExpectationSuite(name="entree_silver")
    for colonne, (mini, maxi) in REGLES.items():
        suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column=colonne, mostly=SEUIL))
        suite.add_expectation(gx.expectations.ExpectColumnValuesToBeBetween(
            column=colonne, min_value=mini, max_value=maxi, mostly=SEUIL))

    source = contexte.data_sources.add_spark("spark")
    definition = source.add_dataframe_asset("courses").add_batch_definition_whole_dataframe("lot")
    rapport = definition.get_batch({"dataframe": df}).validate(suite)

    return [
        (
            datetime.now(), lot,
            r.expectation_config.kwargs["column"],
            "valeur présente" if "not_be_null" in r.expectation_config.type else "valeur dans l'intervalle",
            round(100.0 - (r.result.get("unexpected_percent") or 0), 2),
            r.success,
        )
        for r in rapport.results
    ]


def ajouter_sans_doublon(df, chemin):
    """Ajoute seulement les trajets absents : relancer l'étape ne crée jamais de doublon."""
    df = df.dropDuplicates(["course_id"])
    if not DeltaTable.isDeltaTable(spark, chemin):
        df.write.format("delta").partitionBy("mois").save(chemin)
        return
    (
        DeltaTable.forPath(spark, chemin).alias("ancien")
        .merge(df.alias("nouveau"), "ancien.mois = nouveau.mois AND ancien.course_id = nouveau.course_id")
        .whenNotMatchedInsertAll().execute()
    )


def traiter(brut, mois, origine):
    lot = f"{origine} {mois}"
    propre = normaliser(brut, mois).withColumn("origine", F.lit(origine)).persist()
    controles = controler_qualite(propre, lot)
    if not all(reussi for *_, reussi in controles):
        return controles   # lot refusé : rien n'entre dans Silver

    valide = est_valide()
    ajouter_sans_doublon(propre.where(valide).drop("dans_le_mois"), SILVER)
    ajouter_sans_doublon(propre.where(~valide), QUARANTAINE)
    print(lot, ":", propre.count(), "lignes reçues,", propre.where(~valide).count(), "en quarantaine")
    propre.unpersist()
    return controles


controles = []

# Les fichiers mensuels : seulement ceux qui ne sont pas encore dans Silver.
deja_faits = []
if DeltaTable.isDeltaTable(spark, SILVER):
    deja_faits = [r.mois for r in spark.read.format("delta").load(SILVER)
                  .where("origine = 'fichier'").select("mois").distinct().collect()]
fichiers = spark.read.format("delta").load(table("bronze", "courses_fichiers"))
for (mois,) in fichiers.select("mois").distinct().orderBy("mois").collect():
    if mois not in deja_faits:
        controles += traiter(fichiers.where(F.col("mois") == mois).drop("mois"), mois, "fichier")

# Les trajets reçus en flux : le batch les retraite avec tous les contrôles.
chemin_flux = table("bronze", "courses_flux")
if DeltaTable.isDeltaTable(spark, chemin_flux):
    flux = spark.read.format("delta").load(chemin_flux)
    if not flux.isEmpty():
        controles += traiter(lire_message_cdc(flux), MOIS_FLUX, "flux")

# L'historique des contrôles est conservé dans Gold et montré dans le tableau de bord.
if controles:
    colonnes = "date_controle timestamp, lot string, colonne string, controle string, pct_conforme double, reussi boolean"
    chemin = table("gold", "qualite")
    spark.createDataFrame(controles, colonnes).write.format("delta").mode("append").save(chemin)
    publier(spark.read.format("delta").load(chemin), "qualite")

echecs = [c for c in controles if not c[-1]]
if echecs:
    raise SystemExit(f"Qualité insuffisante, pipeline arrêté : {echecs}")
