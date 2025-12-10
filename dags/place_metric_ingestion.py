from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

try:
    from dags.place_api import get_place_from_api
    
except ImportError:
    import sys
    import os
    sys.path.append(os.path.dirname(os.path.abspath(__file__)))
    from place_api import get_place_from_api

MY_POSTGRES_CONN_ID = "my_postgres_conn"

def ingest_place_metrics(**kwargs):
    get_place_from_api(**kwargs)

def calculate_avg_rating(**kwargs):
    ti = kwargs['ti']
    
    places = ti.xcom_pull(key='places_list', task_ids='extract_place')
    
    if not places:
        raise ValueError("No data found to calculate average rating.")
    
    avg_rating = sum(p['rating'] for p in places) / len(places)
    avg_rating = round(avg_rating, 1)
    print(f"avg_rating: {avg_rating}")
    
    ti.xcom_push(key="avg_rating", value=avg_rating)
    ti.xcom_push(key="total_places", value=len(places))
    
def load_to_db(**kwargs):
    ti = kwargs['ti']
    
    avg_rating = ti.xcom_pull(key="avg_rating",task_ids='transform_place_metrics')
    total_places = ti.xcom_pull(key='total_places', task_ids='extract_place')
    execute_date = kwargs['ds']
    pg_hook = PostgresHook(postgres_conn_id=MY_POSTGRES_CONN_ID)
    sql = """
    INSERT INTO daily_metrics (metric_date, average_rating, places_count, updated_at)
    VALUES (%s, %s, %s, NOW())
    ON CONFLICT (metric_date) DO UPDATE 
    SET average_rating = EXCLUDED.average_rating,
        places_count = EXCLUDED.places_count,
        updated_at = NOW();
    """
    
    pg_hook.run(sql, parameters=(execute_date, avg_rating, total_places))
    
    print("Loaded metrics to the database.")
    
default_args = {
    'owner': 'airflow',
    'retries': 0,
    'retry_delay': timedelta(minutes=5),}

with DAG(
    dag_id='place_metric_ingestion',
    default_args=default_args,
    description='ETL Demo: API -> XCom -> Postgres',
    schedule_interval='@once',  # Chạy 1 lần để test
    start_date=datetime(2023, 1, 1),
    catchup=False
) as dag:
    
    task_extract_place = PythonOperator(
        task_id='extract_place',
        python_callable=ingest_place_metrics,
        provide_context=True,
    )
    
    task_transform_place_metrics = PythonOperator(
        task_id='transform_place_metrics',
        python_callable=calculate_avg_rating,
        provide_context=True,
    )
    
    task_load_to_db = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db,
        provide_context=True,
    )
    
    task_extract_place >> task_transform_place_metrics >> task_load_to_db