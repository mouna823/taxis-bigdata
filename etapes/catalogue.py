"""GOUVERNANCE : vérifie que chaque table et chaque colonne est documentée.

Les descriptions sont dans catalogue.yml. Si une colonne n'y figure pas, l'étape
échoue : impossible d'ajouter une donnée sans dire ce qu'elle est.
"""
import yaml

from commun import creer_spark, publier, table

spark = creer_spark("catalogue")
with open("/app/catalogue.yml") as fichier:
    catalogue = yaml.safe_load(fichier)

lignes, oublis = [], []
for nom_complet, fiche in catalogue["tables"].items():
    couche, nom = nom_complet.split(".")
    df = spark.read.format("delta").load(table(couche, nom))
    nb_lignes = df.count()
    for colonne, type_colonne in df.dtypes:
        description = fiche["colonnes"].get(colonne)
        if description is None:
            oublis.append(f"{nom_complet}.{colonne}")
            continue
        lignes.append((
            couche, nom, colonne, type_colonne, description,
            "oui" if colonne in fiche.get("sensibles", []) else "non",
            fiche["description"], fiche["provenance"], fiche["responsable"], fiche["conservation"], nb_lignes,
        ))

if oublis:
    raise SystemExit(f"Colonnes à documenter dans catalogue.yml : {oublis}")

publier(
    spark.createDataFrame(
        lignes,
        "couche string, nom string, colonne string, type string, description string, sensible string, "
        "description_table string, provenance string, responsable string, conservation string, nb_lignes bigint"),
    "catalogue",
)
print(len(lignes), "colonnes documentées")
