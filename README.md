# Demande de taxis à New York : plateforme décisionnelle Big Data

**Question métier : dans quelles zones envoyer les taxis dans les prochaines heures ?**

La plateforme apprend sur des millions de trajets réels de la ville de New York,
suit les nouveaux trajets en direct et prévoit la demande zone par zone.

Documents : [rapport](docs/rapport.pdf) et [présentation](docs/presentation.html) (à télécharger, puis ouvrir dans un navigateur).

## Démarrer

Il faut Docker, au moins 10 Go de mémoire pour Docker (pic mesuré : 9,2 Go) et 30 Go de disque.
Le premier démarrage télécharge environ 10 Go d'images.

```bash
cp .env.example .env          # puis changer les mots de passe
docker compose up -d --build
```

Le pipeline démarre tout seul, puis se relance toutes les 30 minutes. Suivez le premier
passage dans Airflow, il dure environ 6 minutes : le tableau de bord métier s'affiche ensuite.
Pour le relancer à la main, utilisez le bouton ▶ (Trigger) de `pipeline_taxis`.

| Page | Adresse | Compte |
|---|---|---|
| Tableau de bord métier | http://localhost:8501 | aucun |
| Airflow (pipeline) | http://localhost:8080 | `admin` et `MDP_ADMIN` |
| Grafana (temps réel) | http://localhost:3000 | `admin` et `MDP_ADMIN` |
| MLflow (modèles) | http://localhost:5000 (onglet « Model training ») | aucun |

## Comment ça marche

```mermaid
flowchart LR
    F[Fichiers mensuels<br>NYC TLC] --> BF
    S[Simulateur] --> P[(PostgreSQL)] --> D[Debezium] --> K[[Kafka]] --> BX

    subgraph Bronze
        BF[courses_fichiers]
        BX[courses_flux]
    end
    BF --> Q{Great<br>Expectations}
    BX --> Q
    Q --> SC[Silver<br>courses]
    Q -. lignes invalides .-> QU[Silver<br>quarantaine]

    subgraph Gold
        DB[demande_batch] --> DE[demande]
        DV[demande_vitesse] --> DE
        DE --> CU[cube]
        DE --> VA[variables] --> PR[previsions]
    end
    SC -- chemin batch --> DB
    BX -- chemin temps réel --> DV
    CU --> ST[Streamlit]
    PR --> ST
    DV --> GR[Grafana]
```

### Pourquoi Lambda ?

- Le modèle a besoin d'un gros historique, livré en fichiers mensuels : c'est le **chemin batch**.
- La demande de l'heure en cours doit être visible en quelques secondes : c'est le **chemin temps réel**.
- `gold.demande` réunit les deux : le batch pour les heures terminées, le temps réel ensuite.
- `gold.reconciliation` mesure l'écart entre les deux chemins.

Le risque de Lambda est d'écrire deux fois la même logique. Ici, les deux chemins
appellent les mêmes fonctions, dans `etapes/transformations.py`.

## Lire le code

Chaque fichier fait une seule chose. Suivez cet ordre :

| Fichier | Rôle |
|---|---|
| `etapes/telecharger.py` | Télécharge les fichiers officiels |
| `etapes/simulateur.py` | Rejoue un mois de trajets comme s'ils arrivaient en direct |
| `etapes/transformations.py` | **La logique métier et les règles de qualité** |
| `etapes/temps_reel.py` | Chemin temps réel : Kafka vers Bronze, puis Gold |
| `etapes/bronze.py` | Chemin batch : fichiers vers Bronze |
| `etapes/silver.py` | Contrôle Great Expectations, nettoyage, quarantaine |
| `etapes/gold.py` | Demande, réconciliation, cube Spark SQL, variables du modèle |
| `etapes/modele.py` | Compare des modèles Spark MLlib, suivis dans MLflow |
| `etapes/catalogue.py` | Vérifie que chaque colonne est décrite dans `catalogue.yml` |
| `etapes/rgpd.py` | Efface les trajets trop anciens |
| `dags/pipeline_taxis.py` | L'ordre des étapes dans Airflow |
| `dashboard/app.py` | Tableau de bord métier |

## Répartition possible à trois

| Rôle | Fichiers |
|---|---|
| Ingestion, lakehouse et qualité | `telecharger`, `simulateur`, `debezium/`, `temps_reel`, `bronze`, `silver` |
| Analytics et ML | `transformations`, `gold`, `modele` |
| Orchestration, visualisation et gouvernance | `dags/`, `dashboard/`, `grafana/`, `catalogue`, `rgpd`, `postgres/` |

## Démonstration en direct

1. **Grafana** : les trajets arrivent, une heure de trajets passe en 2 minutes.
2. **Airflow** : lancer `pipeline_taxis` et suivre les étapes.
3. **Tableau de bord, « En direct »** : l'écart entre le batch et le temps réel.
4. **« Où aller ? »** : la carte des prévisions, heure par heure, sur 24 heures.
5. **MLflow** : la comparaison des modèles.
6. **« Qualité »**, puis **« Catalogue et RGPD »**.

Pour montrer que la qualité bloque vraiment le pipeline, mettez `SEUIL = 0.999` dans
`etapes/silver.py` et relancez : l'étape `silver` échoue. Remettez ensuite `0.85`.

## Commandes utiles

```bash
docker compose ps                         # état des services
docker compose logs -f temps-reel         # suivre le chemin temps réel
docker compose run --rm --no-deps --entrypoint "/opt/spark-env/bin/python -m pytest -q -p no:cacheprovider" airflow tests
docker compose down                       # arrêter en gardant les données
docker compose down -v                    # arrêter et TOUT effacer
```

## Sécurité et RGPD

- Un compte PostgreSQL par usage : `source`, `debezium`, `pipeline`, et `lecteur` en lecture seule.
- Mots de passe dans `.env`, jamais dans Git. Pages accessibles depuis votre ordinateur seulement.
- L'heure de départ est arrondie au quart d'heure dans Silver. Pourboire, paiement et passagers restent dans Bronze.
- La recette est masquée sous 5 trajets. Les trajets reçus en flux sont effacés après 30 jours, et Kafka les garde 7 jours.

## Limites connues

- Tout tourne sur une seule machine, avec un seul serveur Kafka : aucune tolérance à la perte d'un serveur.
- Les échanges entre conteneurs et la page MLflow ne sont pas protégés par mot de passe ou chiffrement.
- Le direct est un rejeu d'un vrai mois de trajets, pas un branchement sur de vrais taxis.
- Le modèle ignore la météo, les jours fériés et les événements.
- Streamlit remplace Superset (« ou équivalent » dans le cahier des charges).

## En cas de problème

| Symptôme | Solution |
|---|---|
| Un service s'arrête avec le code 137 | Mémoire insuffisante : Docker Desktop, Settings, Resources, ou `.wslconfig` avec WSL |
| `telechargement` échoue | Vérifier l'accès à Internet, puis relancer `docker compose up -d` |
| Sous Windows, `init.sh` ou `demarrer_airflow.sh` ne se lance pas | Fins de ligne modifiées par Git : garder le fichier `.gitattributes` fourni |
| Repartir de zéro | `docker compose down -v`, puis `docker compose up -d` |

## Données

[NYC Taxi & Limousine Commission, Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
Les mois utilisés se changent dans `.env`. Prenez des mois qui se suivent.
