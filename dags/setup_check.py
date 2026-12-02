"""Smoke-test DAG: proves Airflow can reach the source DB, the lake and the CSVs."""
from datetime import datetime
from pathlib import Path

from airflow.sdk import dag, task

# @dag Turns the function below it into an Airflow pipeline
@dag(
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["setup"],
)
def setup_check():

    @task
    #Turns a Python function into one step (a task) in the pipeline
    def check_source_db():
        from ingestion.connections import source_db_conn

        with source_db_conn() as conn, conn.cursor() as cur:
            cur.execute("select version()")
            #The returned value is saved by Airflow (as an XCom) and visible in the UI
            return cur.fetchone()[0]

    @task
    def check_lake():
        from ingestion.connections import lake_bucket, lake_client

        s3 = lake_client()
        key = "_setup_check/hello.txt"
        s3.put_object(Bucket=lake_bucket(), Key=key, Body=b"lake is reachable")
        return s3.get_object(Bucket=lake_bucket(), Key=key)["Body"].read().decode()

    @task
    def check_olist_files():
        files = sorted(p.name for p in Path("/opt/airflow/data/raw/olist").glob("*.csv"))
        if len(files) != 9:
            #Makes the task fail, and it turns red. A task that can't do its job should fail loudly, not quietly pass
            raise ValueError(f"Expected 9 Olist CSVs, found {len(files)}: {files}")
        return files

    check_source_db()
    check_lake()
    check_olist_files()

#Registers the DAG. Without this line, Airflow won't see it. This is a common beginner bug
setup_check()

#Airflow re-reads every DAG file about every 30 seconds. Heavy imports at the top would slow that down for every DAG. Importing inside the task means they load only when the task actually runs
#Why: a DAG (Directed Acyclic Graph) is a pipeline in Airflow: a set of tasks plus the order they run in. This first one doesn't move any data. It runs 3 checks in parallel to prove every connection works from inside Airflow, the same way it will when real pipelines run.