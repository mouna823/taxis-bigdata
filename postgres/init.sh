#!/bin/bash
# Crée les deux bases et un compte par usage (principe du moindre privilège).
set -e
psql -v ON_ERROR_STOP=1 -U postgres \
  -v source="$MDP_SOURCE" -v debezium="$MDP_DEBEZIUM" \
  -v pipeline="$MDP_PIPELINE" -v lecteur="$MDP_LECTEUR" <<'SQL'
CREATE ROLE source   LOGIN PASSWORD :'source';                 -- l'application qui enregistre les trajets
CREATE ROLE debezium LOGIN REPLICATION PASSWORD :'debezium';   -- lit le journal des modifications
CREATE ROLE pipeline LOGIN PASSWORD :'pipeline';               -- écrit les résultats
CREATE ROLE lecteur  LOGIN PASSWORD :'lecteur';                -- tableaux de bord, lecture seule
CREATE DATABASE exploitation;
CREATE DATABASE decisionnel OWNER pipeline;

-- 1) Base source : les trajets, tels que l'application les enregistre
\connect exploitation
CREATE TABLE courses (
    id                    BIGINT PRIMARY KEY,
    vendorid              INT,
    tpep_pickup_datetime  TIMESTAMP,
    tpep_dropoff_datetime TIMESTAMP,
    pulocationid          INT,
    dolocationid          INT,
    trip_distance         DOUBLE PRECISION,
    total_amount          DOUBLE PRECISION,
    insere_le             TIMESTAMPTZ DEFAULT now()
);
GRANT SELECT, INSERT, DELETE ON courses TO source;
GRANT SELECT ON courses TO debezium;
CREATE PUBLICATION courses_pub FOR TABLE courses WITH (publish = 'insert');

-- 2) Base décisionnelle : les résultats lus par Streamlit et Grafana
\connect decisionnel
SET ROLE pipeline;
CREATE SCHEMA restitution;
GRANT USAGE ON SCHEMA restitution TO lecteur;
ALTER DEFAULT PRIVILEGES IN SCHEMA restitution GRANT SELECT ON TABLES TO lecteur;

CREATE TABLE restitution.demande_vitesse (
    heure       TIMESTAMP,
    zone        INT,
    nb_courses  BIGINT,
    recette     DOUBLE PRECISION,
    PRIMARY KEY (heure, zone)
);
CREATE TABLE restitution.suivi_flux (
    horodatage         TIMESTAMPTZ DEFAULT now(),
    lignes_recues      BIGINT,
    lignes_par_seconde DOUBLE PRECISION,
    duree_lot_s        DOUBLE PRECISION
);
SQL
