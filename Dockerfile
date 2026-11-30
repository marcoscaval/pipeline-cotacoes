# Use o MESMO número de versão que está na linha "image:" do seu docker-compose.yml
# (exemplo: apache/airflow:3.1.8). Se as versões forem diferentes, o Airflow pode falhar.
FROM apache/airflow:3.3.2

COPY requirements.txt requirements-dbt.txt /tmp/

# Bibliotecas usadas pela extração (ambiente do Airflow)
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# dbt em um ambiente virtual separado, no caminho que a DAG espera
RUN python -m venv /home/airflow/dbt_venv \
    && /home/airflow/dbt_venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt
