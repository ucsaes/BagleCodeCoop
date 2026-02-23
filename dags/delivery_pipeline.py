from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'user',
    'start_date': datetime(2024, 1, 1),
    'retries': 0, # 실습용이라 재시도 끔
}

with DAG(
    dag_id='delivery_pipeline_v1',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['delivery', 'spark']
) as dag:

    # 1. 데이터 생성 (MongoDB 적재)
    t1_gen = BashOperator(
        task_id='generate_data',
        bash_command='python3 /home/jovyan/scripts/generate.py 500' 
        # 500건 생성
    )

    # 2. 데이터 수집 (MongoDB -> MinIO Parquet)
    t2_ingest = BashOperator(
        task_id='ingest_data',
        bash_command='python3 /home/jovyan/scripts/ingest.py'
    )

    # 3. 데이터 변환 (Spark 지표 계산)
    t3_transform = BashOperator(
        task_id='transform_data',
        bash_command='python3 /home/jovyan/scripts/transform.py'
    )

    # 실행 순서
    t1_gen >> t2_ingest >> t3_transform