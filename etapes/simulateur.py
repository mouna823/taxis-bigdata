"""Rejoue un mois de trajets réels dans PostgreSQL, comme s'ils arrivaient en direct.

Un trajet est enregistré quand il se termine, comme dans un vrai taxi.
"""
import os
import time

import pandas as pd
from psycopg2.extras import execute_values

from commun import MOIS_FLUX, SOURCES, connexion

COLONNES = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "PULocationID", "DOLocationID", "trip_distance", "total_amount",
]
PAS = pd.Timedelta(minutes=float(os.environ.get("MINUTES_PAR_SECONDE", "0.5")))

trajets = pd.read_parquet(f"{SOURCES}/courses_{MOIS_FLUX}.parquet", columns=COLONNES)
trajets = trajets[trajets["tpep_dropoff_datetime"].dt.strftime("%Y-%m") == MOIS_FLUX]
trajets = trajets.sort_values("tpep_dropoff_datetime", kind="stable").reset_index(drop=True)

base = connexion("exploitation", "source", os.environ["MDP_SOURCE"])
curseur = base.cursor()

# Après un redémarrage, on reprend là où on s'était arrêté.
curseur.execute("SELECT coalesce(max(id), -1) + 1 FROM courses")
position = curseur.fetchone()[0]
horloge = trajets["tpep_dropoff_datetime"].iloc[min(position, len(trajets) - 1)]
if position == 0:
    horloge += pd.Timedelta(hours=12)   # au tout premier démarrage, 12 h arrivent d'un coup
print(f"Départ du direct au {horloge}, trajet n° {position}")

while position < len(trajets):
    depart = time.time()
    horloge += PAS
    fin = trajets["tpep_dropoff_datetime"].searchsorted(horloge)
    lot = trajets.iloc[position:fin]
    if len(lot):
        lignes = [(int(i), *valeurs) for i, valeurs in zip(lot.index, lot.astype(object).values.tolist())]
        execute_values(
            curseur,
            "INSERT INTO courses (id, vendorid, tpep_pickup_datetime, tpep_dropoff_datetime, "
            "pulocationid, dolocationid, trip_distance, total_amount) VALUES %s",
            lignes,
        )
        base.commit()
        position = fin
    time.sleep(max(0, 1 - (time.time() - depart)))

print("Tous les trajets du mois ont été rejoués.")
