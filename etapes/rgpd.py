"""RGPD : efface les trajets individuels plus anciens que la durée de conservation.

Seules les tables contenant des trajets individuels reçus en flux sont concernées.
Les tables Gold ne contiennent que des totaux.
"""
import os

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from commun import CONSERVATION_JOURS, connexion, creer_spark, table

spark = creer_spark("rgpd")

bronze = DeltaTable.forPath(spark, table("bronze", "courses_flux"))
# La table est découpée par jour : on efface des jours entiers, sans gêner le flux qui écrit aujourd'hui.
bronze.delete(F.col("jour") < F.date_sub(F.current_date(), CONSERVATION_JOURS))
bronze.vacuum()   # supprime aussi les anciens fichiers du disque

with connexion("exploitation", "source", os.environ["MDP_SOURCE"]) as base:
    curseur = base.cursor()
    curseur.execute("DELETE FROM courses WHERE insere_le < now() - %s * INTERVAL '1 day'", (CONSERVATION_JOURS,))
    print(curseur.rowcount, "trajets effacés dans la base source")
