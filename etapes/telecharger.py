"""Télécharge les fichiers officiels de la ville de New York (NYC TLC)."""
import io
import json
import os
import shutil
import urllib.request
import zipfile

import shapefile
from pyproj import Transformer

from commun import MOIS_FLUX, MOIS_HISTORIQUE, SOURCES

SITE = "https://d37ci6vzurychx.cloudfront.net"


def telecharger(url, fichier):
    if os.path.exists(fichier):
        print("Déjà présent :", fichier)
        return
    print("Téléchargement :", url)
    with urllib.request.urlopen(url) as reponse, open(fichier + ".tmp", "wb") as sortie:
        shutil.copyfileobj(reponse, sortie)
    os.rename(fichier + ".tmp", fichier)   # le fichier n'apparaît que s'il est complet


def creer_carte(archive_zip, fichier_geojson):
    """Convertit la carte officielle des zones au format GeoJSON (latitude, longitude)."""
    with zipfile.ZipFile(archive_zip) as z:
        contenu = {n[-3:]: io.BytesIO(z.read(n)) for n in z.namelist() if n[-4:] in (".shp", ".dbf", ".shx")}
    carte = shapefile.Reader(**contenu)
    vers_gps = Transformer.from_crs("EPSG:2263", "EPSG:4326", always_xy=True)

    def convertir(points):
        # Un point sur trois suffit à l'affichage et allège la carte.
        reduits = points[:-1:3] + [points[-1]] if len(points) > 30 else points
        return [[round(v, 5) for v in vers_gps.transform(x, y)] for x, y in reduits]

    zones = []
    for element in carte.iterShapeRecords():
        forme = element.shape.__geo_interface__
        polygones = forme["coordinates"] if forme["type"] == "MultiPolygon" else [forme["coordinates"]]
        zones.append({
            "type": "Feature",
            "id": element.record["LocationID"],
            "properties": {},
            "geometry": {
                "type": "MultiPolygon",
                "coordinates": [[convertir(list(anneau)) for anneau in p] for p in polygones],
            },
        })
    with open(fichier_geojson, "w") as sortie:
        json.dump({"type": "FeatureCollection", "features": zones}, sortie)


if __name__ == "__main__":
    os.makedirs(SOURCES, exist_ok=True)
    os.makedirs("/data/mlflow", exist_ok=True)
    for mois in MOIS_HISTORIQUE + [MOIS_FLUX]:
        telecharger(f"{SITE}/trip-data/yellow_tripdata_{mois}.parquet", f"{SOURCES}/courses_{mois}.parquet")
    telecharger(f"{SITE}/misc/taxi_zone_lookup.csv", f"{SOURCES}/zones.csv")
    telecharger(f"{SITE}/misc/taxi_zones.zip", f"{SOURCES}/zones.zip")
    creer_carte(f"{SOURCES}/zones.zip", f"{SOURCES}/zones.geojson")
    print("Sources prêtes.")
