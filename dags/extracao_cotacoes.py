from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

from src.extracao import rodar_pipeline_extracao

DBT = "/home/airflow/dbt_venv/bin/dbt"
DBT_ARGS = "--project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt"

with DAG(
    dag_id="extracao_cotacoes",
    description="Extrai cotações e materializa o star schema via dbt",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["cotacoes", "raw", "dbt"],
) as dag:
    extrair_dados_api = PythonOperator(
        task_id="extrair_dados_api",
        python_callable=rodar_pipeline_extracao,
    )
    dbt_run = BashOperator(task_id="dbt_run", bash_command=f"{DBT} run {DBT_ARGS}")
    dbt_test = BashOperator(task_id="dbt_test", bash_command=f"{DBT} test {DBT_ARGS}")

    extrair_dados_api >> dbt_run >> dbt_test
