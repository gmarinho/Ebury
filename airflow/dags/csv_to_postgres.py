from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from pathlib import Path
import pandas as pd
import tempfile
import logging
import os

logger = logging.getLogger(__name__)


# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Configuration - easy to change for different environments
CONFIG = {
    'source_type': 'local',
    'local_path': '/opt/airflow/data',
    's3_bucket': 'my-bucket',
    's3_prefix': 'data',
    'table_name': 'customer_transactions'
}


def get_file_path(filename: str, source_type: str = 'local') -> str:

    if source_type == 'local':
        return str(Path(CONFIG['local_path']) / filename)
    elif source_type == 's3':
        return f"s3://{CONFIG['s3_bucket']}/{CONFIG['s3_prefix']}/{filename}"
    else:
        raise ValueError(f"Unsupported source type: {source_type}")


def load_csv_to_pg(**context):
    csv_file_path = get_file_path(f"{CONFIG['table_name']}.csv", CONFIG['source_type'])
    
    table_name = CONFIG['table_name']
    schema = 'raw'
    
    postgres_hook = PostgresHook(postgres_conn_id='postgres_raw')
    
    table_list_query = f"""
    select exists (
        select from information_schema.tables 
        where table_schema = '{schema}' 
        and table_name = '{table_name}'
    )
    """
    table_exists = postgres_hook.get_first(table_list_query)[0]
    
    if not table_exists:
        logger.info(f"Table {schema}.{table_name} doesn't exist, creating...")
        
        # Read entire CSV to properly infer types, keeping all as strings initially
        df_sample = pd.read_csv(csv_file_path, dtype=str, nrows=1000)
        
        dtype_mapping = {
            'int64': 'BIGINT',
            'float64': 'DOUBLE PRECISION',
            'object': 'TEXT',
            'bool': 'BOOLEAN',
            'datetime64[ns]': 'TIMESTAMP'
        }
        
        columns_def = []
        csv_columns = []
        for col, dtype in df_sample.dtypes.items():
            pg_type = dtype_mapping.get(str(dtype), 'TEXT')
            columns_def.append(f'"{col}" {pg_type}')
            csv_columns.append(f'"{col}"')
        
        columns_def.append('_load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP')
        
        create_table_sql = f"""
        create table {schema}.{table_name} (
            {', '.join(columns_def)}
        )
        """
        
        postgres_hook.run(create_table_sql)
        logger.info(f"Table {schema}.{table_name} created")
        
        context['ti'].xcom_push(key='csv_columns', value=csv_columns)
    else:
        logger.info(f"Table {schema}.{table_name} already exist")
        col_query = f"""
        select column_name 
        from information_schema.columns 
        where table_schema = '{schema}' 
        and table_name = '{table_name}'
        and column_name != '_load_timestamp'
        order by ordinal_position
        """
        columns = postgres_hook.get_records(col_query)
        csv_columns = [f'"{col[0]}"' for col in columns]
        context['ti'].xcom_push(key='csv_columns', value=csv_columns)
    
    csv_columns = context['ti'].xcom_pull(key='csv_columns')
    
    temp_file_path = None
    if CONFIG['source_type'] == 's3':
        s3_hook = S3Hook(aws_conn_id='aws_default')
        temp_file = tempfile.NamedTemporaryFile(mode='w+b', delete=False, suffix='.csv')
        temp_file_path = temp_file.name
        temp_file.close()
        s3_key = f"{CONFIG['s3_prefix']}/{CONFIG['table_name']}.csv"
        
        s3_object = s3_hook.get_key(
            key=s3_key,
            bucket_name=CONFIG['s3_bucket']
        )
        s3_object.download_file(temp_file_path)
        csv_file_path = temp_file_path
    
    copy_sql = f"""
    copy {schema}.{table_name} ({', '.join(csv_columns)})
    from stdin 
    with (format csv, header true, delimiter ',')
    """
    
    postgres_hook.copy_expert(copy_sql, csv_file_path)
    
    logger.info(f"Loaded data into {schema}.{table_name}")
    
    if temp_file_path:
        os.unlink(temp_file_path)
    
    result = postgres_hook.get_first(f"select count(*) from {schema}.{table_name}")
    row_count = result[0]
    
    context['ti'].xcom_push(key='schema_name', value=schema)
    context['ti'].xcom_push(key='table_name', value=table_name)
    context['ti'].xcom_push(key='rows_loaded', value=row_count)
    context['ti'].xcom_push(key='source_path', value=csv_file_path)
    
    logger.info(f"Loaded {row_count} rows")


def verify_data(**context):

    postgres_hook = PostgresHook(postgres_conn_id='postgres_raw')
    table_name = CONFIG['table_name']
    
    result = postgres_hook.get_first(f"select count(*) as count from raw.{table_name}")
    row_count = result[0]
    logger.info(f"Total rows loaded: {row_count}")
    
    context['ti'].xcom_push(key='rows_loaded', value=row_count)


# Initialize the DAG
dag = DAG(
    'csv_to_postgres',
    default_args=default_args,
    description='Load CSV data into PostgreSQL',
    schedule_interval=None,  # Manual trigger
    catchup=False,
    tags=['csv', 'postgres', 'pandas', 'etl'],
)

load_csv_task = PythonOperator(
    task_id='load_csv_to_pg',
    python_callable=load_csv_to_pg,
    provide_context=True,
    dag=dag,
)

verify_data_task = PythonOperator(
    task_id='verify_data_loaded',
    python_callable=verify_data,
    provide_context=True,
    dag=dag,
)

trigger_dbt_dag = TriggerDagRunOperator(
    task_id='trigger_dbt_dag',
    trigger_dag_id='dbt_run',
    wait_for_completion=False,
    dag=dag,
)

load_csv_task >> verify_data_task >> trigger_dbt_dag
