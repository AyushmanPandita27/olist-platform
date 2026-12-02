"""Shared connection helpers.

All settings come from environment variables, which docker-compose.yml
passes into the Airflow container. Nothing is hard-coded here.
"""
import os

import boto3
import psycopg2


def source_db_conn():
    """Open a connection to the shop's Postgres database (source-db)."""
    return psycopg2.connect(
        host=os.environ["SOURCE_DB_HOST"],
        port=int(os.environ["SOURCE_DB_PORT"]),
        user=os.environ["SOURCE_DB_USER"],
        password=os.environ["SOURCE_DB_PASSWORD"],
        dbname=os.environ["SOURCE_DB_NAME"],
    )


def lake_client():
    """Return an S3 client pointed at the RustFS data lake."""
    return boto3.client("s3", endpoint_url=os.environ["LAKE_ENDPOINT"])


def lake_bucket():
    """Name of the lake bucket."""
    return os.environ["LAKE_BUCKET"]