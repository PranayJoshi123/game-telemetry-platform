from airflow import DAG
from airflow.operators.bash_operator import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'telemetry_pipeline',
    default_args=default_args,
    description='A simple DAG to orchestrate game telemetry analytics',
    schedule_interval=timedelta(days=1),
    catchup=False
)

t1 = BashOperator(
    task_id='validate_data_lake',
    bash_command='echo "Validating data lake Parquet partitions..."',
    dag=dag,
)

t2 = BashOperator(
    task_id='aggregate_daily_metrics',
    bash_command='echo "Running DuckDB daily aggregations... placeholder..."',
    dag=dag,
)

t1 >> t2
