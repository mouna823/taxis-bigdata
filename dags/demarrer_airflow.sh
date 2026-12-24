#!/bin/bash
# Fixe le mot de passe du compte "admin" (celui du fichier .env), puis démarre Airflow.
echo "{\"admin\": \"$MDP_ADMIN\"}" > /opt/airflow/mots_de_passe.json
exec airflow standalone
