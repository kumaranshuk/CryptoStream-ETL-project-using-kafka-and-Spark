from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "you",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="cryptostream",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval=timedelta(minutes=10),
    catchup=False,
) as dag:

    run_scraper = BashOperator(
        task_id="run_scraper_once",
        bash_command="python /opt/scraper/scraper.py 10"
    )

    run_spark = BashOperator(
        task_id="run_spark_stream",
        bash_command=(
            "docker exec -d spark "
            "/opt/spark/bin/spark-submit "
            "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2,"
            "org.postgresql:postgresql:42.3.3 "
            "/opt/spark/scripts/spark_streaming.py"
        )
    )

    run_scraper >> run_spark
