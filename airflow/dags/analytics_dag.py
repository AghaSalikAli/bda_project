"""
Airflow DAG for Spark Analytics
Processes data using Spark for OLAP queries and KPI calculations
Submits jobs to Spark cluster via docker SDK
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
import logging
import os

default_args = {
    'owner': 'bda_project',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=1),
}


def submit_spark_job(**context):
    """Submit Spark job to cluster using Docker SDK"""
    import docker
    
    logging.info("Submitting Spark job to cluster...")
    
    client = docker.from_env()
    
    # Spark submit command
    spark_cmd = [
        "/spark/bin/spark-submit",
        "--master", "spark://spark-master:7077",
        "--deploy-mode", "client",
        "--driver-memory", "1g",
        "--executor-memory", "1g",
        "--conf", "spark.pyspark.python=python3",
        "--conf", "spark.pyspark.driver.python=python3",
        "--packages", "org.mongodb.spark:mongo-spark-connector_2.12:3.0.2",
        "--conf", "spark.mongodb.input.uri=mongodb://mongodb:27017/ecommerce_stream.fact_orders",
        "/opt/spark-jobs/kpi_analytics_cluster.py",
        "mongodb://mongodb:27017", "redis", "6379"
    ]
    
    try:
        # Execute in spark-master container
        container = client.containers.get("spark-master")
        exit_code, output = container.exec_run(spark_cmd, stream=True)
        
        # Stream output
        for chunk in output:
            logging.info(chunk.decode('utf-8', errors='ignore'))
        
        logging.info("Spark job completed successfully!")
        return True
        
    except Exception as e:
        logging.error(f"Spark job failed: {e}")
        raise


# ============ DAG DEFINITION ============

with DAG(
    'ecommerce_analytics_pipeline',
    default_args=default_args,
    description='Spark analytics and OLAP cube generation',
    schedule_interval='*/2 * * * *',  # Every 2 minutes
    catchup=False,
    max_active_runs=1,
    tags=['ecommerce', 'analytics', 'spark', 'olap']
) as dag:
    
    # Submit Spark job to cluster - handles all KPIs, OLAP cubes, and BI data
    spark_analysis = PythonOperator(
        task_id='spark_kpi_analysis',
        python_callable=submit_spark_job,
        provide_context=True
    )
