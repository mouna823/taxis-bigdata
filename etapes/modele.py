"""MACHINE LEARNING : prévoir le nombre de courses des 24 prochaines heures, zone par zone.

Deux modèles Spark MLlib sont comparés à deux calculs très simples, pour vérifier que
l'apprentissage sert à quelque chose. Chaque essai est enregistré dans MLflow.
Le modèle gardé est celui qui a la plus petite RMSE : cette mesure punit surtout les
grosses erreurs, celles qui laisseraient beaucoup de clients sans taxi.
"""
import mlflow
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import functions as F

from commun import MODELE, creer_spark, publier, table

VARIABLES = ["heure_jour", "jour", "week_end", "il_y_a_24h", "il_y_a_48h",
             "il_y_a_7j", "il_y_a_14j", "habitude", "moyenne_7j"]

spark = creer_spark("modele")
donnees = spark.read.format("delta").load(table("gold", "variables")).persist()
connues = donnees.where("nb_courses IS NOT NULL")
a_prevoir = donnees.where("nb_courses IS NULL")

# On apprend sur le passé et on teste sur les 7 derniers jours, jamais l'inverse.
coupure = connues.agg(F.max("heure") - F.expr("INTERVAL 7 DAYS")).first()[0]
apprentissage = connues.where(F.col("heure") <= coupure)
test = connues.where(F.col("heure") > coupure)


def mesurer(previsions):
    """mae = erreur moyenne en nombre de courses ; r2 = 1 pour un modèle parfait."""
    return {
        m: RegressionEvaluator(labelCol="nb_courses", predictionCol="prevision", metricName=m).evaluate(previsions)
        for m in ("mae", "rmse", "r2")
    }


mlflow.set_experiment("prevision-demande-taxis")
resultats = []

# Deux références sans apprentissage.
references = {"Référence : semaine dernière": "il_y_a_7j", "Référence : moyenne de 3 semaines": "habitude"}
for nom, colonne in references.items():
    with mlflow.start_run(run_name=nom):
        scores = mesurer(test.withColumn("prevision", F.col(colonne).cast("double")))
        mlflow.log_metrics(scores)
    resultats.append((nom, scores["mae"], scores["rmse"], scores["r2"]))

algorithmes = {
    "Régression linéaire": LinearRegression(),
    "Forêt aléatoire": RandomForestRegressor(numTrees=40, maxDepth=10, seed=1),
}
meilleur, meilleure_erreur = None, float("inf")
for nom, algorithme in algorithmes.items():
    with mlflow.start_run(run_name=nom):
        algorithme.setLabelCol("nb_courses").setPredictionCol("prevision")
        assembleur = VectorAssembler(inputCols=VARIABLES, outputCol="features")
        modele = Pipeline(stages=[assembleur, algorithme]).fit(apprentissage)
        scores = mesurer(modele.transform(test))
        mlflow.log_params({"algorithme": nom, "test_apres": str(coupure), "variables": ", ".join(VARIABLES)})
        mlflow.log_metrics(scores)
        mlflow.spark.log_model(modele, artifact_path="modele", dfs_tmpdir="/data/mlflow/tmp")
        print(nom, scores)
    resultats.append((nom, scores["mae"], scores["rmse"], scores["r2"]))
    if scores["rmse"] < meilleure_erreur:
        meilleur, meilleure_erreur, meilleur_nom = modele, scores["rmse"], nom

print("Modèle retenu :", meilleur_nom)
meilleur.write().overwrite().save(MODELE)


def enregistrer(df, nom):
    df.write.format("delta").mode("overwrite").save(table("gold", nom))
    publier(df, nom)


enregistrer(
    spark.createDataFrame(resultats, "modele string, mae double, rmse double, r2 double")
    .withColumn("retenu", F.col("modele") == meilleur_nom),
    "evaluation",
)
# Les 7 jours de test (prévu et réel) et les 24 prochaines heures (réel inconnu).
enregistrer(
    meilleur.transform(test.unionByName(a_prevoir))
    .select("heure", "zone", "nb_courses", F.greatest("prevision", F.lit(0.0)).alias("prevision")),
    "previsions",
)
