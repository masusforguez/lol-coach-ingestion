"""DAG de Airflow: programa la ingesta directa y verifica que el lago tenga datos.

A propósito no contiene lógica: cada tarea llama a `ingestion.ops`, que se prueba
con pytest sin Airflow. Así el DAG se puede leer de un vistazo y el
comportamiento está cubierto por los tests normales del proyecto.

Airflow no se instala en Windows (y en producción sería otro entorno), por lo que
el proyecto no lo añade a requirements.txt. Para usarlo:

    pip install "apache-airflow>=2.9"
    export AIRFLOW_HOME=~/airflow            # Windows: $env:AIRFLOW_HOME
    airflow db migrate
    airflow dags list | grep lol

El DAG escribe en el lago y en el estado de dlt del proyecto. Configura
LOL_LAKE / LOL_STATE si quieres otra ubicación.
"""
from __future__ import annotations

import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from pendulum import datetime

from ingestion import ops

LAKE = os.getenv("LOL_LAKE", "data/lake")
STATE = os.getenv("LOL_STATE", "data/state")
BASE_URL = os.getenv("SOURCES__API__BASE_URL", "http://127.0.0.1:8000")
ADMIN_TOKEN = os.getenv("SOURCES__API__ADMIN_TOKEN", "")
# Minutos de tiempo simulado que avanza cada ejecución. Con una fuente real no
# haría falta; aquí es lo que genera partidas nuevas entre pasadas.
CLOCK_MINUTES = int(os.getenv("LOL_CLOCK_MINUTES", "120"))

with DAG(
    dag_id="lol_coach_ingest",
    description="Ingesta dlt del prototipo LoL Coach y verificación del lago",
    schedule="0 * * * *",              # cada hora: el reloj simulado avanza 2 h por pasada
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,                  # dos pasadas a la vez pelearían por el mismo lago
    default_args={"retries": 2, "retry_delay": 300},
    tags=["ingestion", "dlt", "lol-coach"],
) as dag:

    check_source = PythonOperator(
        task_id="check_source",
        python_callable=ops.api_health,
        op_kwargs={"base_url": BASE_URL},
    )

    advance_clock = PythonOperator(
        task_id="advance_simulated_clock",
        python_callable=ops.advance_clock,
        op_kwargs={"base_url": BASE_URL, "minutes": CLOCK_MINUTES, "admin_token": ADMIN_TOKEN},
    )

    ingest = PythonOperator(
        task_id="ingest_direct",
        python_callable=ops.ingest_direct,
        op_kwargs={"base_url": BASE_URL, "lake": LAKE, "state": STATE},
    )

    digest = PythonOperator(
        task_id="lake_digest",
        python_callable=ops.lake_digest,
        op_kwargs={"lake": LAKE},
    )

    verify = PythonOperator(
        task_id="verify_ingest",
        python_callable=ops.verify_ingest,
        op_kwargs={"digest": "{{ ti.xcom_pull(task_ids='lake_digest') }}"},
    )

    # Cadena explícita: no se ingiere sin fuente viva, ni se da por bueno sin verificar.
    check_source >> advance_clock >> ingest >> digest >> verify
