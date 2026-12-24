"""Toute la chaîne batch, dans l'ordre. Chaque tâche lance un petit programme du dossier etapes/."""
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="pipeline_taxis",
    description="Bronze, Silver, Gold, modèle, catalogue et RGPD",
    schedule="*/30 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
) as dag:

    def etape(nom):
        return BashOperator(task_id=nom, bash_command=f"/opt/spark-env/bin/python /app/etapes/{nom}.py")

    verifier_flux = BashOperator(
        task_id="verifier_flux",
        bash_command="curl -fsS http://debezium:8083/connectors/courses/status | grep -q '\"tasks\":\\[{\"id\":0,\"state\":\"RUNNING\"'",
    )

    verifier_flux >> etape("bronze") >> etape("silver") >> etape("gold") >> etape("modele") >> etape("catalogue") >> etape("rgpd")
