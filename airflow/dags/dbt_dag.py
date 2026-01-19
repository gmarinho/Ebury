from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    "dbt_run",
    default_args=default_args,
    description="Run dbt models",
    schedule_interval=None,
    catchup=False,
    tags=["dbt", "transformation"],
)

# Test dbt connection
dbt_debug = BashOperator(
    task_id="dbt_debug",
    bash_command="cd /opt/airflow/dbt/ebury_dbt && dbt debug --profiles-dir /opt/airflow/dbt --target prod",
    dag=dag,
)

# Run dbt models
dbt_run = BashOperator(
    task_id="dbt_run",
    bash_command="cd /opt/airflow/dbt/ebury_dbt && dbt run --profiles-dir /opt/airflow/dbt --target prod",
    dag=dag,
)

# Test dbt models
dbt_test = BashOperator(
    task_id="dbt_test",
    bash_command="cd /opt/airflow/dbt/ebury_dbt && dbt test --profiles-dir /opt/airflow/dbt --target prod",
    dag=dag,
)

# Generate dbt documentation
dbt_docs = BashOperator(
    task_id="dbt_docs_generate",
    bash_command="cd /opt/airflow/dbt/ebury_dbt && dbt docs generate --profiles-dir /opt/airflow/dbt --target prod",
    dag=dag,
)

dbt_debug >> dbt_run >> dbt_test >> dbt_docs
