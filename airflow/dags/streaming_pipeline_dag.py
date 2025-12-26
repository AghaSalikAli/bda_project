"""
Airflow DAG for Real-Time E-commerce Data Pipeline
Orchestrates data generation, processing, archiving, and analytics
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.mongo.hooks.mongo import MongoHook
from airflow.utils.dates import days_ago
import json
import logging

# Default arguments for DAG
default_args = {
    'owner': 'bda_project',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# ============ TASK FUNCTIONS ============

def generate_streaming_data(**context):
    """Generate and insert streaming data to MongoDB"""
    import sys
    sys.path.append('/opt/airflow/data_generator')
    
    from data_generator import EcommerceDataGenerator, validate_generated_data
    from pymongo import MongoClient
    
    logging.info("Starting data generation...")
    
    # Connect to MongoDB
    client = MongoClient('mongodb://mongodb:27017')
    db = client['ecommerce_stream']
    
    # Initialize generator
    generator = EcommerceDataGenerator(base_products=1000, base_customers=5000)
    
    # Generate batch
    batch = generator.generate_batch(batch_size=100)
    
    # Validate data
    validation = validate_generated_data(batch['orders'])
    logging.info(f"Data validation: {validation['valid']}")
    
    # Insert to MongoDB
    if batch['orders']:
        db['fact_orders'].insert_many(batch['orders'])
        logging.info(f"Inserted {len(batch['orders'])} orders")
    
    if batch['inventory_updates']:
        db['fact_inventory'].insert_many(batch['inventory_updates'])
        logging.info(f"Inserted {len(batch['inventory_updates'])} inventory updates")
    
    if batch['reviews']:
        db['fact_reviews'].insert_many(batch['reviews'])
        logging.info(f"Inserted {len(batch['reviews'])} reviews")
    
    # Store batch statistics in XCom
    context['ti'].xcom_push(key='batch_stats', value=batch['statistics'])
    
    client.close()
    return batch['statistics']


# ============ DAG DEFINITION ============

with DAG(
    'ecommerce_streaming_pipeline',
    default_args=default_args,
    description='Real-time e-commerce data pipeline with archiving',
    schedule_interval='*/1 * * * *',  # Every minute
    catchup=False,
    max_active_runs=1,
    tags=['ecommerce', 'streaming', 'real-time']
) as dag:
    
    # Task 1: Generate streaming data
    generate_data = PythonOperator(
        task_id='generate_data',
        python_callable=generate_streaming_data,
        provide_context=True
    )
    
    # Task dependencies
    generate_data
