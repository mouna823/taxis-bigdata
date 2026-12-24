"""Tests de la logique métier partagée par le batch et le temps réel."""
import pytest

from commun import creer_spark
from transformations import est_valide, masquer_petits_nombres, normaliser

COLONNES = ["vendorid", "tpep_pickup_datetime", "tpep_dropoff_datetime",
            "pulocationid", "dolocationid", "trip_distance", "total_amount"]
BONNE = ("1", "2021-06-01 08:13:26", "2021-06-01 08:33:26", "161", "237", "2.0", "15.5")


@pytest.fixture(scope="module")
def spark():
    return creer_spark("tests", memoire="1g")


def transformer(spark, *lignes):
    return normaliser(spark.createDataFrame(lignes, COLONNES), "2021-06")


def test_une_bonne_ligne_est_convertie(spark):
    ligne = transformer(spark, BONNE).where(est_valide()).first()
    assert ligne.distance_km == 3.22
    assert ligne.duree_min == 20.0
    assert str(ligne.heure) == "2021-06-01 08:00:00"


def test_heure_exacte_non_conservee(spark):
    assert str(transformer(spark, BONNE).first().debut) == "2021-06-01 08:00:00"


@pytest.mark.parametrize("position, valeur", [
    (6, "-15.5"),                   # montant négatif
    (5, "0"),                       # distance nulle
    (3, "264"),                     # zone inconnue
    (3, None),                      # zone absente
    (1, "2009-01-01 00:00:00"),     # mauvaise date
])
def test_mauvaise_ligne_rejetee(spark, position, valeur):
    ligne = list(BONNE)
    ligne[position] = valeur
    # La bonne ligne sert de modèle pour les types quand la valeur est absente.
    resultat = transformer(spark, BONNE, tuple(ligne)).where(est_valide())
    assert resultat.count() == 1


def test_doublon_reconnu(spark):
    df = transformer(spark, BONNE, BONNE)
    assert df.dropDuplicates(["course_id"]).count() == 1


def test_petites_recettes_masquees(spark):
    df = spark.createDataFrame([(4, 80.0), (5, 100.0)], "nb_courses int, recette double")
    assert [ligne.recette for ligne in masquer_petits_nombres(df).collect()] == [None, 100.0]
